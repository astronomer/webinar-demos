"""
Briefings: approved Cortex Agent answers, inside the Airflow UI.

Reads agent_briefings with the same SnowflakeHook and connection the Dags use, so there
are no extra credentials. Runs in the API server process.

- Briefings (left nav)    every approved briefing, newest first
- Dag run tab "Briefing"  the briefing a cortex_revenue_briefing run published

On Astro the API server does not receive Environment Manager connections (tasks do), so
the deployment also needs AIRFLOW_CONN_SNOWFLAKE_ASTROTRIPS as a secret environment variable.

Every route requires an Airflow login (the UI session cookie or a bearer token).
"Clear all" (DELETE /api/briefings) also requires edit rights on cortex_revenue_briefing.
"""

import asyncio
import base64
import time
from pathlib import Path
from typing import Any

from airflow.api_fastapi.core_api.security import requires_access_dag, requires_authenticated
from airflow.plugins_manager import AirflowPlugin
from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).parent
SNOWFLAKE_CONN_ID = "snowflake_astrotrips"
BRIEFING_DAG_ID = "cortex_revenue_briefing"
CACHE_SECONDS = 30  # each Snowflake query wakes the warehouse; don't do it on every click


def _data_uri(name: str) -> str:
    """Nav icons go straight into <img src> without the deployment's base path. On Astro,
    Airflow lives under /<deployment-id>/, so an absolute /briefings/... icon 404s there.
    A data URI has no path at all."""
    svg = (BASE_DIR / "static" / name).read_bytes()
    return "data:image/svg+xml;base64," + base64.b64encode(svg).decode()


ICON = _data_uri("icon.svg")
ICON_DARK = _data_uri("icon-dark.svg")

_COLUMNS = [
    "briefing_id", "dag_run_id", "question", "answer", "agent_sql",
    "approved_by", "reviewer_note", "approved_at",
]
_SQL = f"SELECT {', '.join(_COLUMNS)} FROM agent_briefings ORDER BY approved_at DESC LIMIT 100"

_cache: dict[str, Any] = {"at": 0.0, "rows": None}
_cache_lock = asyncio.Lock()

app = FastAPI(title="Briefings", dependencies=[Depends(requires_authenticated())])
app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")


def _fetch_briefings() -> list[dict[str, Any]]:
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    rows = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID).get_records(_SQL)
    briefings = []
    for row in rows:
        item = dict(zip(_COLUMNS, row))
        item["approved_at"] = item["approved_at"].isoformat() if item["approved_at"] else None
        item["agent_sql"] = [s.strip() for s in (item["agent_sql"] or "").split("\n;\n") if s.strip()]
        briefings.append(item)
    return briefings


@app.get("/api/briefings")
async def list_briefings(refresh: bool = False) -> dict[str, Any]:
    async with _cache_lock:
        fresh = time.monotonic() - _cache["at"] < CACHE_SECONDS
        if refresh or not fresh or _cache["rows"] is None:
            try:
                _cache["rows"] = await asyncio.to_thread(_fetch_briefings)
            except Exception as e:
                detail = f"Snowflake query failed: {e}"
                if "isn't defined" in str(e):
                    detail += (
                        f". This page runs in the API server, which on Astro does not receive "
                        f"Environment Manager connections. Add a secret deployment environment "
                        f"variable AIRFLOW_CONN_{SNOWFLAKE_CONN_ID.upper()} with the connection JSON."
                    )
                raise HTTPException(status_code=502, detail=detail)
            _cache["at"] = time.monotonic()
    return {"briefings": _cache["rows"], "age_seconds": round(time.monotonic() - _cache["at"])}


def _delete_briefings() -> int:
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
    (count,) = hook.get_first("SELECT COUNT(*) FROM agent_briefings")
    hook.run("DELETE FROM agent_briefings")
    return count


# Deleting needs edit rights on the Dag that writes the table, not just a login.
@app.delete(
    "/api/briefings",
    dependencies=[Depends(requires_access_dag("PUT", param_dag_id=BRIEFING_DAG_ID))],
)
async def clear_briefings() -> dict[str, int]:
    async with _cache_lock:
        try:
            deleted = await asyncio.to_thread(_delete_briefings)
        except Exception as e:
            raise HTTPException(status_code=502, detail=f"Snowflake delete failed: {e}")
        _cache.update(at=time.monotonic(), rows=[])
    return {"deleted": deleted}


@app.get("/ui", response_class=FileResponse)
async def ui():
    return FileResponse(BASE_DIR / "static" / "index.html")


class BriefingsPlugin(AirflowPlugin):
    name = "briefings"

    fastapi_apps = [{"app": app, "url_prefix": "/briefings", "name": "Briefings"}]

    external_views = [
        {
            "name": "Briefings",
            "href": "briefings/ui",
            "destination": "nav",
            "nav_top_level": True,  # own entry in the left nav, not under Browse
            "url_route": "briefings",
            "icon": ICON,
            "icon_dark_mode": ICON_DARK,
        },
        {
            "name": "Briefing",
            "href": "briefings/ui?run_id={RUN_ID}",
            "destination": "dag_run",
            "url_route": "briefing-run",
            "icon": ICON,
            "icon_dark_mode": ICON_DARK,
            "applies_to": {"dag_id": [BRIEFING_DAG_ID]},
        },
    ]
