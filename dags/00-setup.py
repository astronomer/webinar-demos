"""
Set up the AstroTrips warehouse and the Cortex Agent for the demo.

    schema -> truncate -> fixtures -> cortex_objects -> create_agent

cortex_objects creates a Cortex Analyst semantic view and a Cortex Search
service over customer feedback; create_agent creates the Cortex Agent that
uses both (dags/01 runs it). The agent is created from code with the Snowflake
provider, so it is versioned with the pipeline and can be recreated any time.
"""

from airflow.configuration import AIRFLOW_HOME
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.snowflake.operators.cortex_agent import SnowflakeCortexAgentCreateOperator
from airflow.sdk import dag, chain

from include.cortex_agent import (
    AGENT_DATABASE,
    AGENT_NAME,
    AGENT_SCHEMA,
    AGENT_SPEC,
    SNOWFLAKE_CONN_ID,
)


@dag(template_searchpath=f"{AIRFLOW_HOME}/include/sql", tags=["setup"])
def setup():

    _schema = SQLExecuteQueryOperator(
        task_id="schema",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="schema.sql",
        split_statements=True,
    )

    _truncate = SQLExecuteQueryOperator(
        task_id="truncate",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="truncate.sql",
        split_statements=True,
    )

    _fixtures = SQLExecuteQueryOperator(
        task_id="fixtures",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="fixtures.sql",
        split_statements=True,
    )

    # Semantic view + Cortex Search service. They read tables recreated above,
    # so they are (re)built after the fixtures are in.
    _cortex_objects = SQLExecuteQueryOperator(
        task_id="cortex_objects",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="cortex_objects.sql",
        split_statements=True,
    )

    _create_agent = SnowflakeCortexAgentCreateOperator(
        task_id="create_agent",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        database=AGENT_DATABASE,
        schema=AGENT_SCHEMA,
        agent_name=AGENT_NAME,
        create_mode="orReplace",  # setup owns the agent definition
        **AGENT_SPEC,
    )

    chain(_schema, _truncate, _fixtures, _cortex_objects, _create_agent)


setup()
