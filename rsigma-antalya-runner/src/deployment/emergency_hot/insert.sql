INSERT INTO emergency_logs
    (tenant, source, event_id, raw_ref, time_basis, event_time, ingested_at, generation, payload, rule_payload)
SELECT tenant, source, event_id, raw_ref, time_basis,
       fromUnixTimestamp64Micro(event_time_us), fromUnixTimestamp64Micro(ingested_at_us),
       generation, payload, rule_payload
FROM input('tenant String, source String, event_id String, raw_ref String, time_basis String,
            event_time_us Int64, ingested_at_us Int64, generation String, payload String, rule_payload String')
FORMAT JSONEachRow
