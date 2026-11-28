CREATE TABLE emergency_logs
(
    tenant String,
    source String,
    event_id String,
    raw_ref String,
    time_basis String,
    event_time DateTime64(6, 'UTC'),
    ingested_at DateTime64(6, 'UTC'),
    generation String,
    payload String,
    rule_payload String
)
ENGINE = MergeTree
ORDER BY (tenant, source, event_time, event_id)
