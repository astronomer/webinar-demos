-- Drop first (referencing tables before referenced ones) so this setup owns the
-- schema even if an older AstroTrips demo left tables with a different column set.
-- Cortex objects sit on top of the tables, so they go first. dags/00-setup.py
-- recreates them from cortex_objects.sql after the fixtures are loaded.
DROP CORTEX SEARCH SERVICE IF EXISTS customer_feedback_search;
DROP SEMANTIC VIEW IF EXISTS route_revenue_sv;
DROP TABLE IF EXISTS agent_briefings;
DROP TABLE IF EXISTS route_revenue_monthly;
DROP TABLE IF EXISTS customer_feedback;
DROP TABLE IF EXISTS daily_planet_report; -- legacy table from older AstroTrips demos
DROP TABLE IF EXISTS cancellations;
DROP TABLE IF EXISTS payments;
DROP TABLE IF EXISTS bookings;
DROP TABLE IF EXISTS routes;
DROP TABLE IF EXISTS promo_codes;
DROP TABLE IF EXISTS customers;
DROP TABLE IF EXISTS planets;

CREATE TABLE IF NOT EXISTS planets (
  planet_id       INTEGER PRIMARY KEY,
  planet_name     VARCHAR NOT NULL,
  base_multiplier FLOAT NOT NULL -- cost multiplier for trips to this planet (e.g. higher landing difficulty)
);

CREATE TABLE IF NOT EXISTS routes (
  route_id       INTEGER PRIMARY KEY,
  destination_id INTEGER NOT NULL REFERENCES planets(planet_id),
  base_fare_usd  INTEGER NOT NULL -- costs for the journey to this route's destination
);

CREATE TABLE IF NOT EXISTS customers (
  customer_id INTEGER PRIMARY KEY,
  full_name   VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS promo_codes (
  promo_code    VARCHAR PRIMARY KEY,
  discount_pct  FLOAT NOT NULL -- 0.10 = 10%
);

CREATE TABLE IF NOT EXISTS bookings (
  booking_id     INTEGER AUTOINCREMENT PRIMARY KEY,
  customer_id    INTEGER NOT NULL REFERENCES customers(customer_id),
  route_id       INTEGER NOT NULL REFERENCES routes(route_id),
  booked_at      TIMESTAMP NOT NULL,
  departure_date DATE NOT NULL,
  return_date    DATE NOT NULL,
  passengers     INTEGER NOT NULL,
  promo_code     VARCHAR
);

CREATE TABLE IF NOT EXISTS payments (
  payment_id  INTEGER AUTOINCREMENT PRIMARY KEY,
  booking_id  INTEGER NOT NULL REFERENCES bookings(booking_id),
  paid_at     TIMESTAMP NOT NULL,
  amount_usd  INTEGER NOT NULL
);

-- Cancellations drive the "why did Europa revenue drop" story. reason_code stays categorical on purpose (honest SQL aggregation, no
-- free text for the model to parse).
CREATE TABLE IF NOT EXISTS cancellations (
  cancellation_id   INTEGER AUTOINCREMENT PRIMARY KEY,
  booking_id        INTEGER NOT NULL REFERENCES bookings(booking_id),
  cancelled_at      TIMESTAMP NOT NULL,
  reason_code       VARCHAR NOT NULL, -- LAUNCH_DELAY, WEATHER, CUSTOMER_REQUEST, MEDICAL, SCHEDULING
  refund_amount_usd INTEGER NOT NULL
);



-- Unstructured data for the Cortex Search tool: what customers wrote to us.
-- planet_name is denormalized on purpose so the search service is a plain
-- single-table SELECT (cheap incremental refresh, filterable attribute).
CREATE TABLE IF NOT EXISTS customer_feedback (
  feedback_id   INTEGER PRIMARY KEY,
  customer_id   INTEGER NOT NULL REFERENCES customers(customer_id),
  planet_name   VARCHAR NOT NULL,
  channel       VARCHAR NOT NULL, -- EMAIL, CHAT, SURVEY, PHONE
  submitted_at  TIMESTAMP NOT NULL,
  feedback_text VARCHAR NOT NULL
);

-- Reporting table built by dags/01-cortex_revenue_briefing.py (build_report).
-- Cash view per calendar month and planet. Grain: (report_month, planet_name).
-- The Cortex Analyst semantic view (route_revenue_sv) sits on top of it.
CREATE TABLE IF NOT EXISTS route_revenue_monthly (
  report_month               DATE NOT NULL,     -- first day of the month
  planet_name                VARCHAR,           -- nullable on purpose: the DQ checks own this rule
  new_bookings               INTEGER NOT NULL,  -- bookings made in the month (by booked_at)
  new_passengers             INTEGER NOT NULL,
  booked_net_fare_usd        NUMBER(12,2) NOT NULL, -- gross fare minus promo discount, by booked_at
  payments_usd               NUMBER(12,2) NOT NULL, -- cash in, by paid_at
  cancellations              INTEGER NOT NULL,  -- by cancelled_at
  launch_delay_cancellations INTEGER NOT NULL,
  refunds_usd                NUMBER(12,2) NOT NULL, -- cash out, by cancelled_at
  net_revenue_usd            NUMBER(12,2) NOT NULL, -- payments_usd - refunds_usd
  loaded_at                  TIMESTAMP_NTZ NOT NULL
);

-- Agent output that a human approved. Written by publish_briefing, after the
-- ApprovalOperator. Nothing reaches this table without a reviewer's sign-off.
CREATE TABLE IF NOT EXISTS agent_briefings (
  briefing_id    INTEGER AUTOINCREMENT PRIMARY KEY,
  dag_run_id     VARCHAR NOT NULL,
  question       VARCHAR NOT NULL,
  answer         VARCHAR NOT NULL,
  agent_sql      VARCHAR,          -- SQL Cortex Analyst generated and ran
  approved_by    VARCHAR,
  reviewer_note  VARCHAR,
  approved_at    TIMESTAMP_TZ NOT NULL
);
