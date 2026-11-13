"""
Turn a raw Cortex Agent :run response into something a human can review.

SnowflakeCortexAgentOperator returns the full non-streaming response from
Snowflake. It is a list of content blocks: thinking, tool_use, tool_result,
text, table, chart, suggested_queries. Observed shape (schema_version v2):

- text            {"type": "text", "text": "..."}                  the answer
- tool_use        {"type": "tool_use", "tool_use": {"name", "type", "input"}}
                  Cortex Analyst SQL is a tool_use named "system_execute_sql"
                  with the SQL in input.sql
- tool_result     {"type": "tool_result", "tool_result": {"name", "status", "content": [{"json": ...}]}}
                  Cortex Search hits are in json.search_results
- table           {"type": "table", "table": {"query_id", "result_set": {"data", "resultSetMetaData"}}}
- metadata        top level: orchestration_model, usage.tokens_consumed[...]

Parsing is defensive on purpose. The docs say new block types can appear, so
unknown blocks are ignored instead of breaking the pipeline.
"""

from typing import Any

from airflow.providers.snowflake.hooks.cortex_agent import SnowflakeCortexAgentHook


class AgentResponseError(ValueError):
    """The agent ran, but its answer must not move downstream."""


def _blocks(response: dict[str, Any], kind: str) -> list[dict[str, Any]]:
    return [b.get(kind, {}) for b in response.get("content", []) if b.get("type") == kind]


def _markdown_table(table: dict[str, Any], max_rows: int = 20) -> str:
    result_set = table.get("result_set", {})
    columns = [c.get("name", "") for c in result_set.get("resultSetMetaData", {}).get("rowType", [])]
    rows = result_set.get("data", [])[:max_rows]
    if not columns or not rows:
        return ""
    lines = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    lines += ["| " + " | ".join("" if v is None else str(v) for v in row) + " |" for row in rows]
    return "\n".join(lines)


def summarize(response: dict[str, Any]) -> dict[str, Any]:
    """Extract the answer and its evidence. Raise if the run must not be trusted."""
    status = response.get("status", "completed")
    if status != "completed":
        raise AgentResponseError(f"Cortex Agent run ended with status {status!r}, expected 'completed'.")

    # TOOL_NOT_ACCESSIBLE and friends come back as warnings on a 200 response.
    # An agent that silently lost a tool would still write a confident answer,
    # so a warning is a failure here, not a log line.
    if warnings := response.get("warnings"):
        raise AgentResponseError(f"Cortex Agent returned warnings: {warnings}")

    answer = SnowflakeCortexAgentHook.get_text_response(response).strip()
    if not answer:
        raise AgentResponseError("Cortex Agent returned no text answer.")

    tool_uses = _blocks(response, "tool_use")
    tool_results = _blocks(response, "tool_result")

    if failed := [r.get("name") for r in tool_results if r.get("status") not in (None, "success")]:
        raise AgentResponseError(f"Cortex Agent tool calls failed: {failed}")

    sql = [u["input"]["sql"] for u in tool_uses if u.get("type") == "system_execute_sql" and u.get("input", {}).get("sql")]

    feedback_ids = sorted(
        {
            hit.get("doc_id")
            for r in tool_results
            for c in r.get("content", [])
            for hit in (c.get("json") or {}).get("search_results", [])
            if hit.get("doc_id")
        },
        key=lambda x: int(x) if str(x).isdigit() else x,
    )

    tables = [_markdown_table(t) for t in _blocks(response, "table")]

    metadata = response.get("metadata", {})
    usage = [
        {
            "model": u.get("model_name"),
            "role": u.get("model_role"),
            "input_tokens": u.get("input_tokens", {}).get("total"),
            "output_tokens": u.get("output_tokens", {}).get("total"),
        }
        for u in metadata.get("usage", {}).get("tokens_consumed", [])
    ]

    return {
        "answer": answer,
        "sql": sql,
        "evidence_tables": [t for t in tables if t],
        "feedback_ids": feedback_ids,
        "tools_used": sorted({u.get("name") for u in tool_uses if u.get("name")}),
        "orchestration_model": metadata.get("orchestration_model"),
        "usage": usage,
    }
