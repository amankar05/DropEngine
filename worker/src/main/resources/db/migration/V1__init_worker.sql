CREATE TABLE worker_control (
    id INT PRIMARY KEY,
    paused BOOLEAN NOT NULL DEFAULT FALSE,
    outbox_relay_paused BOOLEAN NOT NULL DEFAULT FALSE,
    simulated_delay_ms INT NOT NULL DEFAULT 120,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO worker_control (id, paused, outbox_relay_paused, simulated_delay_ms)
VALUES (1, FALSE, FALSE, 120)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE payment_executions (
    id UUID PRIMARY KEY,
    checkout_attempt_id UUID NOT NULL UNIQUE,
    request_event_id UUID NOT NULL,
    hold_id UUID NOT NULL,
    event_id UUID NOT NULL,
    seat_id UUID NOT NULL,
    buyer_id UUID NOT NULL,
    amount_cents BIGINT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED')),
    payment_reference TEXT NOT NULL,
    failure_reason TEXT NULL,
    result_event_id UUID NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE worker_outbox_events (
    id UUID PRIMARY KEY,
    aggregate_type TEXT NOT NULL,
    aggregate_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED')),
    attempts INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 10,
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    locked_by TEXT NULL,
    locked_at TIMESTAMPTZ NULL,
    published_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_worker_outbox_pending ON worker_outbox_events (status, next_retry_at, created_at)
    WHERE status IN ('PENDING', 'PROCESSING');

CREATE TABLE failed_events (
    id UUID PRIMARY KEY,
    event_id UUID NULL,
    checkout_attempt_id UUID NULL,
    topic TEXT NOT NULL,
    partition_key TEXT NULL,
    event_type TEXT NOT NULL,
    payload TEXT NOT NULL,
    attempts INT NOT NULL,
    error_message TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('DEAD_LETTER', 'RESOLVED')),
    first_failed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    last_failed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
