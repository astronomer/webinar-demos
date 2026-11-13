-- Build route_revenue_monthly: a monthly cash view per planet, from the raw
-- AstroTrips tables. Rebuilt in full each run inside one transaction, so a
-- failed load never leaves a half-written table behind. The table itself is
-- never dropped, because the Cortex Analyst semantic view sits on top of it.
--
-- Honesty rule: every number the agent reports is computed here or by
-- Cortex Analyst SQL, never by the model.

BEGIN;

DELETE FROM route_revenue_monthly;

INSERT INTO route_revenue_monthly
WITH bounds AS (
  SELECT
    DATE_TRUNC('month', (SELECT MIN(booked_at) FROM bookings))::DATE AS first_month,
    DATE_TRUNC('month', GREATEST(
      (SELECT MAX(booked_at)    FROM bookings),
      (SELECT MAX(paid_at)      FROM payments),
      (SELECT MAX(cancelled_at) FROM cancellations)
    ))::DATE AS last_month
),
months AS (
  SELECT m.report_month
  FROM (
    SELECT DATEADD(month, ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1, b.first_month)::DATE AS report_month
    FROM TABLE(GENERATOR(ROWCOUNT => 240)), bounds b
  ) m
  WHERE m.report_month <= (SELECT last_month FROM bounds)
),
spine AS (
  SELECT m.report_month, p.planet_name
  FROM months m CROSS JOIN planets p
),
booking_facts AS (
  SELECT
    b.booking_id,
    p.planet_name,
    b.booked_at,
    b.passengers,
    -- gross = passengers * base_fare_usd * base_multiplier; discount_pct is a fraction
    b.passengers * r.base_fare_usd * p.base_multiplier * (1 - COALESCE(pc.discount_pct, 0)) AS net_fare_usd
  FROM bookings b
  JOIN routes r       ON r.route_id = b.route_id
  JOIN planets p      ON p.planet_id = r.destination_id
  LEFT JOIN promo_codes pc ON pc.promo_code = b.promo_code
),
booked AS (
  SELECT DATE_TRUNC('month', booked_at)::DATE AS report_month, planet_name,
         COUNT(*) AS new_bookings, SUM(passengers) AS new_passengers, SUM(net_fare_usd) AS booked_net_fare_usd
  FROM booking_facts GROUP BY 1, 2
),
paid AS (
  SELECT DATE_TRUNC('month', pay.paid_at)::DATE AS report_month, bf.planet_name,
         SUM(pay.amount_usd) AS payments_usd
  FROM payments pay JOIN booking_facts bf ON bf.booking_id = pay.booking_id
  GROUP BY 1, 2
),
cancelled AS (
  SELECT DATE_TRUNC('month', c.cancelled_at)::DATE AS report_month, bf.planet_name,
         COUNT(*) AS cancellations,
         COUNT_IF(c.reason_code = 'LAUNCH_DELAY') AS launch_delay_cancellations,
         SUM(c.refund_amount_usd) AS refunds_usd
  FROM cancellations c JOIN booking_facts bf ON bf.booking_id = c.booking_id
  GROUP BY 1, 2
)
SELECT
  s.report_month,
  s.planet_name,
  COALESCE(bk.new_bookings, 0),
  COALESCE(bk.new_passengers, 0),
  COALESCE(bk.booked_net_fare_usd, 0),
  COALESCE(pd.payments_usd, 0),
  COALESCE(cx.cancellations, 0),
  COALESCE(cx.launch_delay_cancellations, 0),
  COALESCE(cx.refunds_usd, 0),
  COALESCE(pd.payments_usd, 0) - COALESCE(cx.refunds_usd, 0),
  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
FROM spine s
LEFT JOIN booked    bk ON bk.report_month = s.report_month AND bk.planet_name = s.planet_name
LEFT JOIN paid      pd ON pd.report_month = s.report_month AND pd.planet_name = s.planet_name
LEFT JOIN cancelled cx ON cx.report_month = s.report_month AND cx.planet_name = s.planet_name
{% if params.simulate_bad_load %}
-- Demo switch (simulate_bad_load=true): a broken upstream extract slips in a
-- row with no planet and a negative payment. The DQ checks must stop it
-- before the agent ever reads this table.
UNION ALL
SELECT '2026-01-01'::DATE, NULL, 0, 0, 0, -25000, 0, 0, 0, -25000, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
{% endif %}
;

COMMIT;
