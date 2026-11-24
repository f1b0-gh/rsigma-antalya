-- Exact alert relation excerpt from ../lo/demos/lo-sqlcoord/infra/postgres/init/01_alerts.sql.
CREATE TYPE alert_status AS ENUM ('new', 'triaged', 'in_progress', 'closed_tp', 'closed_fp');
CREATE TYPE severity AS ENUM ('low', 'medium', 'high', 'critical');

CREATE TABLE alerts (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dedup_key     text NOT NULL UNIQUE,          -- rule + group-by + window; makes ingestion idempotent
    rule_id       text NOT NULL,
    title         text NOT NULL,
    severity      severity NOT NULL,
    status        alert_status NOT NULL DEFAULT 'new',
    assignee      text,
    host_group    text NOT NULL,                 -- access-policy dimension
    host          text,
    "user"        text,
    first_seen    timestamptz NOT NULL,
    last_seen     timestamptz NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    CHECK (last_seen >= first_seen)
);
CREATE INDEX alerts_queue_idx ON alerts (status, severity, last_seen DESC);
