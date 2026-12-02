# AstroTrips Snowflake AI demo (branch: `snowflake-ai`)

Webinar demo: **"Orchestrating data & AI pipelines with Airflow and Snowflake"** (Dec 3
2026, co-hosted with Snowflake). Two Dags:

- `dags/00-setup.py`: schema -> truncate -> fixtures -> `cortex_objects.sql` (semantic view
  `route_revenue_sv` + Cortex Search `customer_feedback_search`) ->
  `SnowflakeCortexAgentCreateOperator` (createMode `orReplace`) from `include/cortex_agent.py`.
- `dags/01-cortex_revenue_briefing.py`: `build_report` (SQL) -> column / table /
  reconciliation checks (common-sql) -> `SnowflakeCortexAgentOperator` -> `review_answer`
  (`include/cortex_response.py`) -> `ApprovalOperator` -> `publish_briefing`
  (`SQLInsertRowsOperator`) into `agent_briefings`.

Plus `plugins/briefings/`: Airflow UI plugin (FastAPI app at `/briefings`, top-level nav entry
"Briefings" and a "Briefing" tab on `cortex_revenue_briefing` runs) that reads `agent_briefings`.

README.md has the demo flow, expected numbers and measured cost. `make start|stop|restart`.

**Honesty rule:** the model never does arithmetic. Numbers come from `build_report` SQL or
Cortex Analyst SQL; the agent's response instructions forbid calculating. Keep it that way.

## Versions (verified end to end 2026-11-13)

- Runtime `astrocrpublic.azurecr.io/runtime-dev:3.4-1-alpha8` (Airflow 3.4.0.dev, Python
  3.14). No GA 3.4 runtime on 2026-11-13 (only runtime-dev alphas and nightlies); swap to
  `runtime:3.4-1` when it ships. The snowflake provider is not preinstalled in this runtime.
- snowflake provider 6.21.0, common-sql 3.0.0, snowflake-connector-python 5.2.0 (pinned).
- **snowflake-connector-python 5.x rejects `authenticator: snowflake` together with a private
  key.** The connection extra must say `"authenticator":"SNOWFLAKE_JWT"`.
- Harmless noise: the connector logs `failed to load region from IMDS` on every Snowflake
  task locally.

## Connection

One connection, `snowflake_astrotrips` (`AIRFLOW_CONN_SNOWFLAKE_ASTROTRIPS` in `.env`,
template in `.env.dist`), key-pair auth via `extra.private_key_content`.
- SQL tasks use a connector session with the connection's warehouse, database, role.
- Cortex hooks call the REST API (`https://{account}.snowflakecomputing.com/api/v2/...`) with
  a key-pair JWT built from the same key. Only auth headers are sent, no role header, so
  REST calls run as the user's **default role**, not `extra.role`.
- The agent's Analyst warehouse and the search service warehouse are rendered from the
  connection via Jinja (`conn.snowflake_astrotrips.extra_dejson.warehouse`).

## Snowflake objects (`ASTROTRIPS.PUBLIC`)

Base tables: planets, routes, customers, promo_codes, bookings, payments, cancellations
(reason_code LAUNCH_DELAY / WEATHER / CUSTOMER_REQUEST / MEDICAL / SCHEDULING),
customer_feedback (14 free text rows). Built: route_revenue_monthly (grain month x planet),
agent_briefings. `promo_codes.discount_pct` is a fraction (0.10 = 10%).

- Agent `ASTROTRIPS_REVENUE_ANALYST`, tools `RevenueAnalyst` (cortex_analyst_text_to_sql on
  the semantic view) and `FeedbackSearch` (cortex_search), model `auto`, budget 180 s /
  64k tokens. Do not touch the older `ASTROTRIPS_AGENT` (a code-execution stub, not ours).
- `schema.sql` drops the search service and semantic view before the tables, and drops the
  legacy `daily_planet_report` from older AstroTrips demos.
- `build_report` never drops `route_revenue_monthly` (the semantic view sits on it):
  BEGIN / DELETE / INSERT / COMMIT. `simulate_bad_load` param appends a NULL planet,
  -25000 payment row via Jinja so all three checks fail; the next normal run cleans it.

## Cortex Agent response (non-streaming, schema_version v2)

Parsed in `include/cortex_response.py`: answer = text blocks; SQL in `tool_use` blocks with
`type == "system_execute_sql"` (`input.sql`, logical SQL against `__revenue`); evidence in
`table` blocks; search hits in `tool_result.content[].json.search_results`; usage and
`orchestration_model` in top-level `metadata`. On the agent-object `:run` path Snowflake
does not accept per-run `models` / `instructions` / `orchestration` overrides.

## Expected results and cost

- Default question answer: Europa net revenue $174,000 (Nov 2025) -> -$312,000 (Dec) ->
  -$54,000 (Jan 2026); refunds $372,000 / $114,000; 4 + 2 LAUNCH_DELAY cancellations;
  payments flat at $60,000. Report reconciles: payments 1,193,200, refunds 507,000.
- Per run ~35 to 45 s, 0.14 to 0.21 credits (~75% prompt cache writes), `auto` resolved to
  `claude-opus-5-5` in AWS_US_WEST_2. Source of truth:
  `SNOWFLAKE.ACCOUNT_USAGE.CORTEX_AGENT_USAGE_HISTORY` (`credits_granular`).
  CORTEX_ENABLED_CROSS_REGION is DISABLED on the account and is not needed.
- Opening the agent in Snowsight Agent Studio can itself trigger a run
  (`interaction_interface = agent_admin_ui`), which also costs credits.

## Driving it headlessly

- Auth: `POST /auth/token` with `admin`/`admin` returns a JWT for `/api/v2`.
- Trigger: `POST /api/v2/dags/{dag}/dagRuns` with `{"logical_date": null, "conf": {...}}`.
- Approve: `PATCH .../dagRuns/{run}/taskInstances/approve_briefing/-1/hitlDetails` with
  `{"chosen_options": ["Approve"], "params_input": {"reviewer_note": "..."}}` (params_input
  keys must match the params exactly). Local simple auth records the responder as `Anonymous`.
- `airflow.cfg` in the project root is a generated default config (Airflow writes it when a
  command runs without one) and is gitignored. Settings belong in `.env` or the Dockerfile.
- New Dag files are not picked up until the dag-processor rescans; `airflow dags reserialize`
  in the dag-processor container forces it. `astro dev parse` catches import errors fast.

## publish_briefing (SQLInsertRowsOperator)

`rows=approve_briefing.output` plus `rows_processor=_briefing_row`, which builds the single row
from the approval and the `review_answer` XCom. `rows` is not a template field, so the XComArg
does NOT create the dependency: `chain(summary, approve_briefing, publish_briefing)` must stay.
`agent_briefings.briefing_id` is AUTOINCREMENT and has gaps (1, then 101). That is normal.

## Briefings plugin (`plugins/briefings/`)

- Runs in the API server. `SnowflakeHook(snowflake_conn_id="snowflake_astrotrips")` works there
  (verified 2026-12-01). Blocking hook calls go through `asyncio.to_thread`; 30 s in-memory cache.
- App-level `Depends(requires_authenticated())` from `airflow.api_fastapi.core_api.security`.
  Locally `SIMPLE_AUTH_MANAGER_ALL_ADMINS=True` injects an admin token into every request, so an
  unauthenticated curl still gets 200. That is expected, not a bug.
- `external_views`: nav entry with `nav_top_level: True`; `dag_run` tab with
  `href: briefings/ui?run_id={RUN_ID}` and `applies_to: {"dag_id": ["cortex_revenue_briefing"]}`.
  The page restores `+` in run ids in case `{RUN_ID}` arrives unencoded.
- "Clear all" = `DELETE /briefings/api/briefings` (`DELETE FROM agent_briefings`), guarded by
  `requires_access_dag("PUT", param_dag_id="cortex_revenue_briefing")`. Inline confirm, Cancel sits
  where the button was. Briefings outlive Dag runs (other env, metadb reset), so "View Dag run"
  links can 404; clearing is the fix.
- **Astro gotchas (hit 2026-12-01 on deployment `2026-12-03-webinar-snowflake-ai`):**
  - The Astro connection is a workspace Environment Manager connection linked to the deployment.
    Tasks get it via the runtime's managed secrets backend; the API server does NOT
    (`conn_id isn't defined`). Fix: secret deployment env var `AIRFLOW_CONN_SNOWFLAKE_ASTROTRIPS` (set and verified working).
  - Nav icons are used verbatim as `<img src>` without the base path, and Astro serves Airflow under
    `/<short-deployment-id>/`, so `/briefings/static/icon.svg` 404s there. Icons are data URIs.
- Markdown via marked + DOMPurify from cdnjs, plain text fallback offline.
- Python changes: restart the API server (`make restart`, or `docker restart` the api-server
  container). Static files reload on refresh.

## Conventions

- DAGs use `from airflow.sdk import dag, chain, task, Param`.
- Writing: no em or en dashes, write "Dag" / "Dags".
