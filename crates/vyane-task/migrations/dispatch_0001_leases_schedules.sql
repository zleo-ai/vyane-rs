CREATE TABLE work_leases (
    owner            TEXT NOT NULL,
    work_id          TEXT NOT NULL,
    holder           TEXT,
    lease_epoch      INTEGER NOT NULL,
    acquired_at_ms   INTEGER,
    heartbeat_at_ms  INTEGER,
    expires_at_ms    INTEGER,
    handoff_from     TEXT,
    handoff_to       TEXT,
    handoff_summary  TEXT,
    handoff_at_ms    INTEGER,
    updated_at_ms    INTEGER NOT NULL,
    PRIMARY KEY (owner, work_id),
    CHECK (lease_epoch >= 0),
    CHECK ((holder IS NULL AND acquired_at_ms IS NULL AND heartbeat_at_ms IS NULL
            AND expires_at_ms IS NULL)
        OR (holder IS NOT NULL AND acquired_at_ms IS NOT NULL AND heartbeat_at_ms IS NOT NULL
            AND expires_at_ms IS NOT NULL)),
    CHECK ((handoff_from IS NULL AND handoff_to IS NULL AND handoff_summary IS NULL
            AND handoff_at_ms IS NULL)
        OR (handoff_from IS NOT NULL AND handoff_to IS NOT NULL AND handoff_summary IS NOT NULL
            AND handoff_at_ms IS NOT NULL)),
    CHECK (handoff_summary IS NULL OR length(handoff_summary) <= 280)
);

CREATE INDEX work_leases_owner_expiry_idx
    ON work_leases(owner, expires_at_ms) WHERE holder IS NOT NULL;

CREATE TABLE work_schedules (
    owner                 TEXT NOT NULL,
    id                    TEXT NOT NULL,
    interval_secs         INTEGER NOT NULL,
    next_due_at_ms        INTEGER NOT NULL,
    enabled               INTEGER NOT NULL,
    max_concurrency       INTEGER NOT NULL,
    in_flight             INTEGER NOT NULL,
    trigger_count         INTEGER NOT NULL,
    last_triggered_at_ms  INTEGER,
    revision              INTEGER NOT NULL,
    updated_at_ms         INTEGER NOT NULL,
    PRIMARY KEY (owner, id),
    CHECK (interval_secs > 0),
    CHECK (enabled IN (0, 1)),
    CHECK (max_concurrency >= 1),
    CHECK (in_flight >= 0),
    CHECK (trigger_count >= 0),
    CHECK (revision >= 0)
);

CREATE INDEX work_schedules_owner_due_idx
    ON work_schedules(owner, enabled, next_due_at_ms);
