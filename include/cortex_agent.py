"""
Cortex Agent definition for the Snowflake AI demo.

dags/00-setup.py creates the agent from this spec with
SnowflakeCortexAgentCreateOperator, and dags/01-cortex_revenue_briefing.py runs
it with SnowflakeCortexAgentOperator. Keeping the spec in code means the agent
is versioned and reviewed like the rest of the pipeline, instead of being
clicked together in Snowsight.

Two tools, one per kind of data:
- RevenueAnalyst  (Cortex Analyst)  structured: text-to-SQL over the
  route_revenue_sv semantic view, which sits on the validated reporting table.
- FeedbackSearch  (Cortex Search)   unstructured: what customers wrote to us.

The fields are Jinja-templated by the create operator, so the warehouse comes
from the Airflow connection instead of being hardcoded.
"""

SNOWFLAKE_CONN_ID = "snowflake_astrotrips"

AGENT_DATABASE = "ASTROTRIPS"
AGENT_SCHEMA = "PUBLIC"
AGENT_NAME = "ASTROTRIPS_REVENUE_ANALYST"

_WAREHOUSE = "{{ conn.snowflake_astrotrips.extra_dejson.warehouse | upper }}"

AGENT_SPEC = {
    "comment": "AstroTrips revenue analyst. Created and run by Airflow (webinar-demos, snowflake-ai branch).",
    "profile": {"display_name": "AstroTrips Revenue Analyst"},
    # "auto" lets Snowflake pick the best orchestration model available in the
    # account's region, so the demo does not depend on cross-region inference.
    "models": {"orchestration": "auto"},
    "instructions": {
        "orchestration": (
            "Use RevenueAnalyst for every number: revenue, payments, refunds, bookings, "
            "passengers and cancellations by month and planet. Use FeedbackSearch to learn "
            "what customers said and why. For questions about a change in revenue, first "
            "quantify the change with RevenueAnalyst, then use FeedbackSearch to explain it."
        ),
        "response": (
            "You write for the AstroTrips leadership team. Start with a one sentence answer. "
            "Then give at most five short bullet points of evidence, then one recommended next "
            "step. Only use numbers returned by RevenueAnalyst, quoted exactly. Never calculate "
            "or estimate a number yourself. When you quote a customer, keep it short and say "
            "which channel it came from. If the data does not answer the question, say so."
        ),
        "sample_questions": [
            {"question": "How did net revenue develop per planet by month?"},
            {"question": "Why did Europa net revenue drop at the end of 2025?"},
            {"question": "What are customers saying about cancelled trips?"},
        ],
    },
    # Hard ceiling per run: whichever limit is hit first ends the request.
    "orchestration": {"budget": {"seconds": 180, "tokens": 64000}},
    "tools": [
        {
            "tool_spec": {
                "type": "cortex_analyst_text_to_sql",
                "name": "RevenueAnalyst",
                "description": (
                    "Monthly revenue per destination planet (Moon, Mars, Europa): bookings, "
                    "passengers, payments, cancellations, launch delay cancellations, refunds "
                    "and net revenue (payments minus refunds)."
                ),
            }
        },
        {
            "tool_spec": {
                "type": "cortex_search",
                "name": "FeedbackSearch",
                "description": (
                    "Free text customer feedback from email, chat, phone and surveys, with the "
                    "planet the customer travelled to or booked."
                ),
            }
        },
    ],
    "tool_resources": {
        "RevenueAnalyst": {
            "semantic_view": f"{AGENT_DATABASE}.{AGENT_SCHEMA}.ROUTE_REVENUE_SV",
            "execution_environment": {"type": "warehouse", "warehouse": _WAREHOUSE},
        },
        "FeedbackSearch": {
            "search_service": f"{AGENT_DATABASE}.{AGENT_SCHEMA}.CUSTOMER_FEEDBACK_SEARCH",
            "id_column": "FEEDBACK_ID",
            "title_column": "CHANNEL",
            "max_results": 8,
        },
    },
}
