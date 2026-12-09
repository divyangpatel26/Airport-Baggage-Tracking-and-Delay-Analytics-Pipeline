# Data model and business rules

| Dataset | Grain | Fields |
|---|---|---|
| airports | airport | airport_code (PK), airport_name, city |
| flights | flight instance | flight_id (PK), airline, origin_airport (FK), destination_airport (FK), departure_time, arrival_time, service_date |
| baggage | bag | bag_id (PK), flight_id (FK), weight_kg, service_date |
| scan_events | raw scan | event_id (logical unique key; duplicates injected), bag_id (FK), airport_code (FK), event_type, event_timestamp |

Airports 1:N flights (both origin and destination), flights 1:N bags, bags 1:N scan events. IDs and text are strings; Silver casts timestamps, date and weight (double).

Expected sequence: CHECKED_IN → SECURITY_SCREENED → SORTED → LOADED → DELIVERED. The first four occur at origin and the last at destination. Scan timestamps are UTC. Ground durations vary by generated airport; these patterns are fictional.

- On time: delivery within 30 minutes of arrival, including exactly 30.
- Delayed: delivered more than 30 minutes after arrival.
- Missing delivery: no valid delivery in closed daily batch.
- Incomplete journey: fewer than five distinct checkpoint types. Independent of delivery status.
- Delay and on-time rates use all bags as denominator; average delivery minutes excludes missing values.
- Checkpoint intervals use chronological adjacent valid scans. Gold includes only expected ground transitions; no flight duration.
- Scan validation flags first matching violation, then deduplicates valid event IDs. The original raw table is retained. Quarantine may contain duplicate IDs by design.
- Warning thresholds: quarantine and missing-delivery rates over 5%; critical checks fail the job.
- All thresholds and simulated airline/airport performance are project-specific.
