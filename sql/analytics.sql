-- Default catalog: baggage_dev. Replace if you used another catalog.
-- Overall KPI tiles
SELECT SUM(total_bags) total_bags, SUM(on_time_bags) on_time_bags,
       SUM(delayed_bags) delayed_bags, SUM(missing_delivery_bags) missing_delivery_bags,
       ROUND(100.0*SUM(on_time_bags)/NULLIF(SUM(total_bags),0),2) on_time_pct
FROM baggage_dev.gold.daily_baggage_kpis;

-- Daily trend
SELECT * FROM baggage_dev.gold.daily_baggage_kpis ORDER BY service_date;

-- Destination airport delays
SELECT destination_airport, SUM(total_bags) total_bags,
       ROUND(100.0*SUM(delayed_bags)/NULLIF(SUM(total_bags),0),2) delay_pct
FROM baggage_dev.gold.airport_performance GROUP BY destination_airport ORDER BY delay_pct DESC;

-- Airline performance
SELECT airline, SUM(total_bags) total_bags,
       ROUND(100.0*SUM(on_time_bags)/NULLIF(SUM(total_bags),0),2) on_time_pct
FROM baggage_dev.gold.airline_performance GROUP BY airline ORDER BY on_time_pct DESC;

-- Weighted checkpoint duration (excludes flight time)
SELECT airport_code, previous_event, event_type,
       ROUND(SUM(avg_minutes*total_transitions)/NULLIF(SUM(total_transitions),0),2) avg_minutes
FROM baggage_dev.gold.checkpoint_performance
GROUP BY airport_code, previous_event, event_type ORDER BY avg_minutes DESC;

-- Exception report
SELECT bag_id, flight_id, airline, destination_airport, missing_checkpoints
FROM baggage_dev.silver.baggage_journey WHERE baggage_status='MISSING_DELIVERY';

-- Quarantine and audit
SELECT error_reason, COUNT(*) rejected FROM baggage_dev.audit.quarantine_events GROUP BY error_reason;
SELECT * FROM baggage_dev.audit.data_quality_results ORDER BY checked_at DESC;
