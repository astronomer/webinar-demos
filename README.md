# AstroTrips: Orchestrating data & AI pipelines with Airflow and Snowflake

Demo for the Astronomer x Snowflake webinar **"Orchestrating data & AI pipelines with Airflow and Snowflake"** (December 3, 2026).

## Project layout

| Path | What |
|---|---|
| `dags/00-setup.py` | Tables, seed data, semantic view, search service, Cortex Agent |
| `dags/01-cortex_revenue_briefing.py` | The demo pipeline |
| `include/cortex_agent.py` | Agent definition (tools, instructions, budget) |
| `include/cortex_response.py` | Parses the agent response, fails on unusable answers |
| `include/sql/` | Schema, fixtures, Cortex objects, report transform |
| `plugins/briefings/` | Airflow UI plugin that shows approved briefings |

Copy `.env.dist` to `.env` and fill in the Snowflake connection. That is the only connection the demo needs.

## The pipeline: `cortex_revenue_briefing`

```
build_report        SQLExecuteQueryOperator        raw tables -> route_revenue_monthly
      |
check_columns       SQLColumnCheckOperator   \
check_table         SQLTableCheckOperator     >   quality gate, agent only runs on data that passed
check_reconciles    SQLCheckOperator         /
      |
ask_agent           SnowflakeCortexAgentOperator  Cortex Analyst + Cortex Search
      |
review_answer       @task                         fails loudly on empty answer, tool error, warning
      |
approve_briefing    ApprovalOperator              a person approves or rejects
      |
publish_briefing    SQLInsertRowsOperator         only approved output reaches agent_briefings
```

### Snowflake objects (created by `setup`)

| Object | What |
|---|---|
| `route_revenue_monthly` | Reporting table. One row per month and planet: bookings, passengers, payments, cancellations, launch delay cancellations, refunds, net revenue. Rebuilt in one transaction by `build_report`. |
| `customer_feedback` | 14 free text messages (email, chat, phone, survey). The unstructured side. |
| `route_revenue_sv` | Semantic view over the report, for Cortex Analyst. |
| `customer_feedback_search` | Cortex Search service over the feedback. |
| `ASTROTRIPS_REVENUE_ANALYST` | The Cortex Agent, defined in `include/cortex_agent.py` and created with `SnowflakeCortexAgentCreateOperator`. Tools: `RevenueAnalyst` and `FeedbackSearch`. Model `auto`. Instructions forbid the model from calculating numbers itself. |
| `agent_briefings` | Approved answers only. |

### Demo flow

`make start` brings Airflow up at http://localhost:8080 (admin/admin), `make stop` shuts it down, `make restart` after changing `requirements.txt` or `.env`.

1. **Setup.** Trigger `setup` (about 35 seconds). It recreates tables, fixtures, the semantic view, the search service and the agent. Optional: open Snowsight, AI, Agent Studio, `ASTROTRIPS_REVENUE_ANALYST`, Configuration, Tools to show the agent Airflow just created.
2. **Happy path.** Trigger `cortex_revenue_briefing` with the default question:
   > *Europa net revenue dropped sharply at the end of 2025. Quantify the drop month by month and explain what drove it, using both the revenue data and what customers told us.*

   The checks pass, the agent runs for about 35 to 45 seconds, then `approve_briefing` waits in `awaiting_input`. Open it, **Required Action**. Expected answer: Europa net revenue goes from **$174,000 (Nov 2025) to -$312,000 (Dec) and -$54,000 (Jan 2026)**. Refunds of **$372,000 and $114,000** for **4 and 2 launch delay cancellations**, while payments stay at $60,000 a month. From the feedback: customers found out from the refund, not from AstroTrips. Recommendation: tell customers before refunding and offer rebooking. Add a reviewer note and approve. Then open **Briefings** in the left nav, or the **Briefing** tab on the run, to show the stored answer without leaving Airflow.
3. **Bad data never reaches the agent.** Trigger again with `simulate_bad_load = true`. A row with no planet and a negative payment slips into the report. All three checks fail on the first try (`retry_on_failure=False`, no retries burned), the logs name the failed checks with actual values (`planet_name null_check: 1`, `payments_usd min: -25000`, `payments_reconcile: False`), and the agent is `upstream_failed`. The next normal run rebuilds the table cleanly.
4. **Reject.** Run once more, with any question (e.g. *Compare net revenue for Moon, Mars and Europa. Which planet is healthiest, and is there feedback that worries you?*) and choose **Reject**. `publish_briefing` is skipped, nothing is stored, and the run's **Briefing** tab says there is no approved briefing.

### The Briefings plugin

`plugins/briefings/` adds the approved briefings to the Airflow UI:

- **Briefings** in the left nav lists every approved briefing, newest first: question, approver, reviewer note, the answer as markdown and the Cortex Analyst SQL.
- A **Briefing** tab on each `cortex_revenue_briefing` run shows the briefing that run published.

It is a FastAPI app inside the API server that reads `agent_briefings` with `SnowflakeHook` and the same `snowflake_astrotrips` connection as the Dags, so there are no extra credentials. Results are cached for 30 seconds because every query wakes the warehouse; **Refresh** skips the cache. **Clear all** deletes every row in `agent_briefings` after an inline confirmation. Use it before a demo, or when briefings point to Dag runs that no longer exist (another environment, or a reset metadata database). Routes require an Airflow login. Locally that is invisible because the simple auth manager runs with all admins.

Python changes need `make restart`. HTML and icon changes show up on reload.

**On Astro**, the plugin needs the connection as a secret deployment environment variable, `AIRFLOW_CONN_SNOWFLAKE_ASTROTRIPS` (same JSON as in `.env`). An Environment Manager connection is enough for the Dags, but the API server, where plugins run, does not receive Environment Manager connections. Without the variable the page shows "The conn_id `snowflake_astrotrips` isn't defined".
