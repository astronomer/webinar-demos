-- Cortex objects for the Snowflake AI demo. Run by dags/00-setup.py after the
-- fixtures are loaded, because both objects read tables that setup recreates.
-- The warehouse comes from the Airflow connection, so nothing is hardcoded.

-- Structured data: the semantic view Cortex Analyst turns questions into SQL
-- against. It describes route_revenue_monthly in business terms.
CREATE OR REPLACE SEMANTIC VIEW route_revenue_sv
  TABLES (
    revenue AS ASTROTRIPS.PUBLIC.ROUTE_REVENUE_MONTHLY
      PRIMARY KEY (report_month, planet_name)
      WITH SYNONYMS ('monthly revenue', 'route revenue', 'planet revenue')
      COMMENT = 'Monthly cash view per destination planet. One row per month and planet. Validated by data quality checks before every agent run.'
  )
  FACTS (
    revenue.f_new_bookings AS new_bookings COMMENT = 'Bookings made in the month',
    revenue.f_new_passengers AS new_passengers COMMENT = 'Passengers on bookings made in the month',
    revenue.f_booked_net_fare AS booked_net_fare_usd COMMENT = 'Fare value booked in the month after promo discounts, USD',
    revenue.f_payments AS payments_usd COMMENT = 'Cash received in the month, USD',
    revenue.f_cancellations AS cancellations COMMENT = 'Trips cancelled in the month',
    revenue.f_launch_delay_cancellations AS launch_delay_cancellations COMMENT = 'Trips cancelled in the month because a launch window slipped',
    revenue.f_refunds AS refunds_usd COMMENT = 'Refunds paid out in the month, USD',
    revenue.f_net_revenue AS net_revenue_usd COMMENT = 'Payments minus refunds in the month, USD. Can be negative.'
  )
  DIMENSIONS (
    revenue.report_month AS report_month
      WITH SYNONYMS = ('month', 'period')
      COMMENT = 'First day of the calendar month',
    revenue.planet AS planet_name
      WITH SYNONYMS = ('destination', 'route', 'planet name')
      COMMENT = 'Destination planet: Moon, Mars or Europa'
  )
  METRICS (
    revenue.total_new_bookings AS SUM(revenue.f_new_bookings),
    revenue.total_new_passengers AS SUM(revenue.f_new_passengers),
    revenue.total_booked_net_fare_usd AS SUM(revenue.f_booked_net_fare),
    revenue.total_payments_usd AS SUM(revenue.f_payments)
      WITH SYNONYMS = ('cash in', 'gross receipts'),
    revenue.total_cancellations AS SUM(revenue.f_cancellations),
    revenue.total_launch_delay_cancellations AS SUM(revenue.f_launch_delay_cancellations),
    revenue.total_refunds_usd AS SUM(revenue.f_refunds)
      WITH SYNONYMS = ('refunds', 'cash out'),
    revenue.total_net_revenue_usd AS SUM(revenue.f_net_revenue)
      WITH SYNONYMS = ('net revenue', 'realized revenue', 'revenue')
      COMMENT = 'Payments minus refunds. Use this for any revenue question.'
  )
  COMMENT = 'AstroTrips monthly revenue by destination planet'
  AI_SQL_GENERATION 'Revenue means total_net_revenue_usd unless the user asks for payments or bookings. Order monthly results by report_month ascending. Always group by planet when the question names or compares planets.';

-- Unstructured data: what customers wrote to us, searchable by meaning.
CREATE OR REPLACE CORTEX SEARCH SERVICE customer_feedback_search
  ON feedback_text
  ATTRIBUTES planet_name, channel
  WAREHOUSE = {{ conn.snowflake_astrotrips.extra_dejson.warehouse }}
  TARGET_LAG = '1 day'
AS
  SELECT
    feedback_id::VARCHAR     AS feedback_id,
    feedback_text,
    planet_name,
    channel,
    submitted_at::VARCHAR    AS submitted_at
  FROM customer_feedback;
