-- AstroTrips seed data (deterministic, arithmetic-checked).
--
-- Story: Europa realized revenue climbs Jul-Nov 2025, then turns negative in
-- Dec 2025 / Jan 2026 as an early-2026 launch window slips and six
-- Europa trips are cancelled (LAUNCH_DELAY, full refund). This is the story the
-- Cortex Agent in dags/01 uncovers.

INSERT INTO planets VALUES
(1001, 'Moon',   0.80),
(1002, 'Mars',   1.20),
(1003, 'Europa', 1.50);

INSERT INTO routes VALUES
(1001, 1001,  5000),  -- Moon,   effective 4000/pax
(1002, 1002, 25000),  -- Mars,   effective 30000/pax
(1003, 1003, 40000);  -- Europa, effective 60000/pax

INSERT INTO promo_codes VALUES
('ASTRO10', 0.10),
('ASTRO20', 0.20);

INSERT INTO customers VALUES
(1001, 'Ava Chen'),
(1002, 'Noah Patel'),
(1003, 'Mia Rodriguez'),
(1004, 'Liam Okafor'),
(1005, 'Zara Kim'),
(1006, 'Omar Hassan'),
(1007, 'Isla Novak'),
(1008, 'Kai Tanaka'),
(1009, 'Freya Lindqvist'),
(1010, 'Diego Alvarez');

-- Gross fare = passengers * base_fare_usd * base_multiplier
INSERT INTO bookings (customer_id, route_id, booked_at, departure_date, return_date, passengers, promo_code) VALUES
(1001, 1001, '2025-07-03 09:10:00', '2025-07-20', '2025-07-24', 2, 'ASTRO10'),  -- Moon, net 7200
(1005, 1002, '2025-07-08 11:00:00', '2025-11-01', '2026-05-01', 1, NULL),  -- Mars, net 30000
(1002, 1001, '2025-07-15 14:30:00', '2025-08-01', '2025-08-05', 3, NULL),  -- Moon, net 12000 -- cancelled
(1007, 1003, '2025-07-22 10:15:00', '2026-02-01', '2027-02-01', 1, NULL),  -- Europa, net 60000
(1003, 1001, '2025-07-28 16:45:00', '2025-08-10', '2025-08-14', 2, 'ASTRO10'),  -- Moon, net 7200
(1004, 1002, '2025-08-05 08:45:00', '2025-12-01', '2026-06-01', 2, NULL),  -- Mars, net 60000
(1006, 1001, '2025-08-12 13:20:00', '2025-08-25', '2025-08-29', 1, NULL),  -- Moon, net 4000
(1008, 1003, '2025-08-19 09:30:00', '2026-01-15', '2027-01-15', 2, 'ASTRO20'),  -- Europa, net 96000 -- CANCELLED (LAUNCH_DELAY)
(1001, 1001, '2025-08-26 15:05:00', '2025-09-05', '2025-09-09', 4, 'ASTRO20'),  -- Moon, net 12800
(1009, 1002, '2025-08-30 10:50:00', '2026-01-10', '2026-07-10', 1, NULL),  -- Mars, net 30000
(1002, 1001, '2025-09-04 09:00:00', '2025-09-18', '2025-09-22', 2, NULL),  -- Moon, net 8000
(1010, 1003, '2025-09-11 11:40:00', '2026-01-20', '2027-01-20', 1, NULL),  -- Europa, net 60000 -- CANCELLED (LAUNCH_DELAY)
(1005, 1001, '2025-09-17 14:15:00', '2025-10-01', '2025-10-04', 3, 'ASTRO10'),  -- Moon, net 10800
(1003, 1002, '2025-09-23 16:30:00', '2026-02-01', '2026-08-01', 2, NULL),  -- Mars, net 60000
(1007, 1001, '2025-09-29 08:20:00', '2025-10-10', '2025-10-13', 1, NULL),  -- Moon, net 4000
(1004, 1003, '2025-10-06 10:05:00', '2026-01-25', '2027-01-25', 2, 'ASTRO20'),  -- Europa, net 96000 -- CANCELLED (LAUNCH_DELAY)
(1006, 1001, '2025-10-13 13:45:00', '2025-10-27', '2025-10-31', 2, NULL),  -- Moon, net 8000
(1008, 1002, '2025-10-20 09:25:00', '2026-03-01', '2026-09-01', 1, NULL),  -- Mars, net 30000 -- cancelled
(1001, 1003, '2025-10-27 15:50:00', '2026-02-10', '2027-02-10', 1, NULL),  -- Europa, net 60000
(1002, 1001, '2025-10-31 11:10:00', '2025-11-12', '2025-11-16', 3, 'ASTRO10'),  -- Moon, net 10800
(1009, 1003, '2025-11-05 10:30:00', '2026-01-18', '2027-01-18', 2, NULL),  -- Europa, net 120000 -- CANCELLED (LAUNCH_DELAY)
(1005, 1001, '2025-11-11 14:00:00', '2025-11-24', '2025-11-28', 1, NULL),  -- Moon, net 4000
(1010, 1002, '2025-11-17 16:15:00', '2026-04-01', '2026-10-01', 2, 'ASTRO20'),  -- Mars, net 48000
(1003, 1001, '2025-11-23 08:40:00', '2025-12-05', '2025-12-09', 4, NULL),  -- Moon, net 16000
(1007, 1003, '2025-11-28 12:25:00', '2026-01-22', '2027-01-22', 1, 'ASTRO10'),  -- Europa, net 54000 -- CANCELLED (LAUNCH_DELAY)
(1004, 1001, '2025-12-03 09:35:00', '2025-12-16', '2025-12-20', 2, NULL),  -- Moon, net 8000
(1006, 1002, '2025-12-09 13:05:00', '2026-05-01', '2026-11-01', 1, NULL),  -- Mars, net 30000
(1008, 1001, '2025-12-15 15:20:00', '2025-12-27', '2025-12-31', 3, 'ASTRO10'),  -- Moon, net 10800
(1002, 1003, '2025-12-20 10:45:00', '2026-01-28', '2027-01-28', 1, NULL),  -- Europa, net 60000 -- CANCELLED (LAUNCH_DELAY)
(1001, 1001, '2025-12-27 11:55:00', '2026-01-08', '2026-01-12', 2, NULL),  -- Moon, net 8000
(1005, 1002, '2026-01-04 09:15:00', '2026-06-01', '2026-12-01', 2, NULL),  -- Mars, net 60000
(1009, 1001, '2026-01-09 14:40:00', '2026-01-21', '2026-01-25', 1, 'ASTRO10'),  -- Moon, net 3600
(1010, 1003, '2026-01-14 16:00:00', '2026-05-01', '2027-05-01', 1, NULL),  -- Europa, net 60000
(1003, 1001, '2026-01-19 08:55:00', '2026-02-01', '2026-02-05', 3, NULL),  -- Moon, net 12000
(1007, 1002, '2026-01-24 12:10:00', '2026-06-15', '2026-12-15', 1, 'ASTRO20'),  -- Mars, net 24000
(1006, 1001, '2026-01-29 15:35:00', '2026-02-10', '2026-02-14', 2, NULL);  -- Moon, net 8000

-- Payments (amount = net = passengers * eff_fare * (1 - discount_pct)).
-- JOIN on booked_at (unique per fixture row) avoids assuming AUTOINCREMENT ids.
INSERT INTO payments (booking_id, paid_at, amount_usd)
WITH fp (booked_at, paid_at, amount_usd) AS (
  SELECT v.booked_at::TIMESTAMP, v.paid_at::TIMESTAMP, v.amount_usd
  FROM (VALUES
    ('2025-07-03 09:10:00', '2025-07-03 09:25:00',   7200),
    ('2025-07-08 11:00:00', '2025-07-08 11:15:00',  30000),
    ('2025-07-15 14:30:00', '2025-07-15 14:45:00',  12000),
    ('2025-07-22 10:15:00', '2025-07-22 10:30:00',  60000),
    ('2025-07-28 16:45:00', '2025-07-28 17:00:00',   7200),
    ('2025-08-05 08:45:00', '2025-08-05 09:00:00',  60000),
    ('2025-08-12 13:20:00', '2025-08-12 13:35:00',   4000),
    ('2025-08-19 09:30:00', '2025-08-19 09:45:00',  96000),
    ('2025-08-26 15:05:00', '2025-08-26 15:20:00',  12800),
    ('2025-08-30 10:50:00', '2025-08-30 11:05:00',  30000),
    ('2025-09-04 09:00:00', '2025-09-04 09:15:00',   8000),
    ('2025-09-11 11:40:00', '2025-09-11 11:55:00',  60000),
    ('2025-09-17 14:15:00', '2025-09-17 14:30:00',  10800),
    ('2025-09-23 16:30:00', '2025-09-23 16:45:00',  60000),
    ('2025-09-29 08:20:00', '2025-09-29 08:35:00',   4000),
    ('2025-10-06 10:05:00', '2025-10-06 10:20:00',  96000),
    ('2025-10-13 13:45:00', '2025-10-13 14:00:00',   8000),
    ('2025-10-20 09:25:00', '2025-10-20 09:40:00',  30000),
    ('2025-10-27 15:50:00', '2025-10-27 16:05:00',  60000),
    ('2025-10-31 11:10:00', '2025-10-31 11:25:00',  10800),
    ('2025-11-05 10:30:00', '2025-11-05 10:45:00', 120000),
    ('2025-11-11 14:00:00', '2025-11-11 14:15:00',   4000),
    ('2025-11-17 16:15:00', '2025-11-17 16:30:00',  48000),
    ('2025-11-23 08:40:00', '2025-11-23 08:55:00',  16000),
    ('2025-11-28 12:25:00', '2025-11-28 12:40:00',  54000),
    ('2025-12-03 09:35:00', '2025-12-03 09:50:00',   8000),
    ('2025-12-09 13:05:00', '2025-12-09 13:20:00',  30000),
    ('2025-12-15 15:20:00', '2025-12-15 15:35:00',  10800),
    ('2025-12-20 10:45:00', '2025-12-20 11:00:00',  60000),
    ('2025-12-27 11:55:00', '2025-12-27 12:10:00',   8000),
    ('2026-01-04 09:15:00', '2026-01-04 09:30:00',  60000),
    ('2026-01-09 14:40:00', '2026-01-09 14:55:00',   3600),
    ('2026-01-14 16:00:00', '2026-01-14 16:15:00',  60000),
    ('2026-01-19 08:55:00', '2026-01-19 09:10:00',  12000),
    ('2026-01-24 12:10:00', '2026-01-24 12:25:00',  24000),
    ('2026-01-29 15:35:00', '2026-01-29 15:50:00',   8000)
  ) v (booked_at, paid_at, amount_usd)
)
SELECT b.booking_id, fp.paid_at, fp.amount_usd
FROM fp JOIN bookings b ON b.booked_at = fp.booked_at;

-- Cancellations. The Europa launch window for early 2026 slipped; those trips
-- are cancelled with LAUNCH_DELAY and fully refunded. A couple of unrelated
-- cancellations exist so LAUNCH_DELAY on Europa is clearly the dominant driver.
INSERT INTO cancellations (booking_id, cancelled_at, reason_code, refund_amount_usd)
WITH fc (booked_at, cancelled_at, reason_code, refund_amount_usd) AS (
  SELECT v.booked_at::TIMESTAMP, v.cancelled_at::TIMESTAMP, v.reason_code, v.refund_amount_usd
  FROM (VALUES
    ('2025-08-19 09:30:00', '2025-12-20 10:00:00', 'LAUNCH_DELAY',  96000),  -- Europa
    ('2025-09-11 11:40:00', '2025-12-20 10:05:00', 'LAUNCH_DELAY',  60000),  -- Europa
    ('2025-10-06 10:05:00', '2025-12-21 09:30:00', 'LAUNCH_DELAY',  96000),  -- Europa
    ('2025-11-05 10:30:00', '2025-12-21 09:35:00', 'LAUNCH_DELAY', 120000),  -- Europa
    ('2025-11-28 12:25:00', '2026-01-05 11:00:00', 'LAUNCH_DELAY',  54000),  -- Europa
    ('2025-12-20 10:45:00', '2026-01-06 11:15:00', 'LAUNCH_DELAY',  60000),  -- Europa
    ('2025-07-15 14:30:00', '2025-07-18 10:00:00', 'CUSTOMER_REQUEST',   6000),  -- Moon
    ('2025-10-20 09:25:00', '2025-11-02 09:00:00', 'MEDICAL',  15000)  -- Mars
  ) v (booked_at, cancelled_at, reason_code, refund_amount_usd)
)
SELECT b.booking_id, fc.cancelled_at, fc.reason_code, fc.refund_amount_usd
FROM fc JOIN bookings b ON b.booked_at = fc.booked_at;


-- Customer feedback (unstructured, for the Cortex Search tool).
-- Consistent with the planted story: the six LAUNCH_DELAY customers (Kai, Diego,
-- Liam, Freya, Isla, Noah) write in after their Europa trips are cancelled. The
-- recurring theme is how they learned about it, not the refund itself, which
-- arrived quickly. Diego rebooked (his May 2026 Europa booking above). Moon and
-- Mars feedback is ordinary, so Europa communication stands out as the signal.
INSERT INTO customer_feedback VALUES
(1, 1001, 'Moon',   'SURVEY', '2025-07-26 18:00:00', 'Lunar trip was smooth from boarding to landing. The low-gravity walk was the highlight. Would book again.'),
(2, 1003, 'Moon',   'SURVEY', '2025-08-16 09:30:00', 'Great crew, but the freeze-dried meals on the return leg were disappointing. Please add more vegetarian options.'),
(3, 1005, 'Mars',   'EMAIL',  '2025-11-03 14:10:00', 'Booked months ahead for Mars and the pre-flight medical prep was well organised. Excited for departure.'),
(4, 1008, 'Mars',   'PHONE',  '2025-11-04 10:00:00', 'Had to cancel my Mars trip for medical reasons. The agent was kind and the partial refund was explained clearly.'),
(5, 1008, 'Europa', 'EMAIL',  '2025-12-22 08:15:00', 'My Europa departure was cancelled and I only found out because a refund showed up in my account. Nobody called or emailed first. The money came back fast, but I had already arranged a year of leave.'),
(6, 1010, 'Europa', 'CHAT',   '2025-12-22 19:40:00', 'Saw a refund for my Europa trip with no explanation. Is the launch delayed or cancelled for good? I want to rebook on the next window, not lose my spot.'),
(7, 1004, 'Europa', 'EMAIL',  '2025-12-23 11:05:00', 'Two seats to Europa refunded without warning. A short message explaining the launch delay would have made all the difference. Please tell me when the next window opens.'),
(8, 1009, 'Europa', 'SURVEY', '2025-12-28 16:20:00', 'Refund received quickly, I will give you that. But learning about a launch delay from my bank statement is not acceptable for a trip of this price.'),
(9, 1001, 'Europa', 'CHAT',   '2026-01-03 13:00:00', 'I am booked for Europa in February and keep hearing about cancellations. Is my launch still on schedule? Nobody has confirmed anything.'),
(10, 1007, 'Europa', 'EMAIL', '2026-01-07 09:45:00', 'Second time I hear about a problem only after the fact. My January Europa trip is refunded and I still do not know why. Considering other providers.'),
(11, 1002, 'Europa', 'PHONE', '2026-01-08 15:30:00', 'Called about my cancelled Europa booking. The agent was helpful and offered to rebook, but this should have been offered before cancelling, not after I called.'),
(12, 1010, 'Europa', 'EMAIL', '2026-01-14 16:30:00', 'Rebooked Europa for May after the delay. Please keep me updated proactively this time.'),
(13, 1006, 'Mars',   'SURVEY', '2026-01-10 12:00:00', 'Mars booking process was easy and the payment confirmation arrived instantly.'),
(14, 1009, 'Moon',   'SURVEY', '2026-01-26 20:15:00', 'Short Moon trip as a consolation after the Europa delay. Lovely experience, crew went out of their way.');
