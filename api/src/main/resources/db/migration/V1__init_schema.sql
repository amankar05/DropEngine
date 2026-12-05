CREATE TABLE events (
    id UUID PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    venue TEXT NOT NULL,
    event_type TEXT NOT NULL CHECK (event_type IN ('CONCERT', 'SINGLE_SEAT_DEMO')),
    starts_at TIMESTAMPTZ NOT NULL,
    is_demo_isolated BOOLEAN NOT NULL DEFAULT FALSE,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE buyer_sessions (
    id UUID PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    display_name TEXT NOT NULL,
    is_simulated BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE event_seats (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    row_label TEXT NOT NULL,
    seat_number INT NOT NULL,
    seat_code TEXT NOT NULL,
    section TEXT NOT NULL,
    price_cents BIGINT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('AVAILABLE', 'HELD', 'BOOKED')),
    active_hold_id UUID NULL,
    held_by_buyer_id UUID NULL REFERENCES buyer_sessions(id),
    hold_expires_at TIMESTAMPTZ NULL,
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_event_seats_code UNIQUE (event_id, seat_code)
);

CREATE INDEX idx_event_seats_event_status ON event_seats (event_id, status);
CREATE INDEX idx_event_seats_held_expires ON event_seats (hold_expires_at) WHERE status = 'HELD';

CREATE TABLE holds (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    seat_id UUID NOT NULL REFERENCES event_seats(id) ON DELETE CASCADE,
    buyer_id UUID NOT NULL REFERENCES buyer_sessions(id),
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'CONFIRMED', 'EXPIRED', 'RELEASED', 'SUPERSEDED')),
    expires_at TIMESTAMPTZ NOT NULL,
    released_at TIMESTAMPTZ NULL,
    release_reason TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE UNIQUE INDEX uq_holds_one_active_per_seat ON holds (seat_id) WHERE status = 'ACTIVE';
CREATE INDEX idx_holds_active_expires ON holds (expires_at) WHERE status = 'ACTIVE';
CREATE INDEX idx_holds_buyer ON holds (buyer_id, created_at DESC);

CREATE TABLE checkout_attempts (
    id UUID PRIMARY KEY,
    hold_id UUID NOT NULL REFERENCES holds(id),
    event_id UUID NOT NULL REFERENCES events(id),
    seat_id UUID NOT NULL REFERENCES event_seats(id),
    buyer_id UUID NOT NULL REFERENCES buyer_sessions(id),
    amount_cents BIGINT NOT NULL,
    payment_mode TEXT NOT NULL DEFAULT 'SUCCEED' CHECK (payment_mode IN ('SUCCEED', 'FAIL')),
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'CONFIRMED', 'FAILED', 'EXPIRED')),
    failure_reason TEXT NULL,
    payment_reference TEXT NULL,
    reversal_recorded BOOLEAN NOT NULL DEFAULT FALSE,
    reversal_reference TEXT NULL,
    reversal_reason TEXT NULL,
    booking_id UUID NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    completed_at TIMESTAMPTZ NULL
);

CREATE UNIQUE INDEX uq_checkout_one_active_per_hold
    ON checkout_attempts (hold_id)
    WHERE status IN ('PENDING', 'CONFIRMED');
CREATE INDEX idx_checkout_status ON checkout_attempts (status, created_at DESC);

CREATE TABLE bookings (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL REFERENCES events(id),
    seat_id UUID NOT NULL REFERENCES event_seats(id),
    hold_id UUID NOT NULL UNIQUE REFERENCES holds(id),
    checkout_attempt_id UUID NOT NULL UNIQUE REFERENCES checkout_attempts(id),
    buyer_id UUID NOT NULL REFERENCES buyer_sessions(id),
    ticket_reference TEXT NOT NULL UNIQUE,
    amount_cents BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_bookings_event_seat UNIQUE (event_id, seat_id)
);

CREATE TABLE tickets (
    id UUID PRIMARY KEY,
    booking_id UUID NOT NULL UNIQUE REFERENCES bookings(id),
    event_id UUID NOT NULL REFERENCES events(id),
    seat_id UUID NOT NULL REFERENCES event_seats(id),
    buyer_id UUID NOT NULL REFERENCES buyer_sessions(id),
    ticket_code TEXT NOT NULL UNIQUE,
    issued_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_tickets_event_seat UNIQUE (event_id, seat_id)
);

CREATE TABLE payment_reversals (
    id UUID PRIMARY KEY,
    checkout_attempt_id UUID NOT NULL UNIQUE REFERENCES checkout_attempts(id),
    hold_id UUID NOT NULL REFERENCES holds(id),
    event_id UUID NOT NULL REFERENCES events(id),
    seat_id UUID NOT NULL REFERENCES event_seats(id),
    buyer_id UUID NOT NULL REFERENCES buyer_sessions(id),
    payment_reference TEXT NOT NULL,
    reversal_reference TEXT NOT NULL UNIQUE,
    amount_cents BIGINT NOT NULL,
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE idempotency_records (
    id UUID PRIMARY KEY,
    buyer_id UUID NOT NULL REFERENCES buyer_sessions(id),
    operation TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    response_status INT NULL,
    response_body TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_idempotency_scope UNIQUE (buyer_id, operation, idempotency_key)
);

CREATE TABLE outbox_events (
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

CREATE INDEX idx_outbox_pending ON outbox_events (status, next_retry_at, created_at)
    WHERE status IN ('PENDING', 'PROCESSING');

CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    consumer_group TEXT NOT NULL,
    event_type TEXT NOT NULL,
    checkout_attempt_id UUID NULL,
    outcome TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE failed_events (
    id UUID PRIMARY KEY,
    event_id UUID NULL,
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

CREATE TABLE domain_activity (
    id BIGSERIAL PRIMARY KEY,
    activity_type TEXT NOT NULL,
    event_id UUID NULL,
    seat_id UUID NULL,
    seat_code TEXT NULL,
    buyer_id UUID NULL,
    hold_id UUID NULL,
    checkout_attempt_id UUID NULL,
    replica_id TEXT NOT NULL,
    message TEXT NOT NULL,
    metadata TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_domain_activity_created ON domain_activity (id DESC);

CREATE TABLE request_metrics (
    id BIGSERIAL PRIMARY KEY,
    operation TEXT NOT NULL,
    outcome TEXT NOT NULL,
    latency_ms DOUBLE PRECISION NOT NULL,
    db_update_ms DOUBLE PRECISION NULL,
    replica_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_request_metrics_op_created ON request_metrics (operation, created_at DESC);

CREATE TABLE load_run_results (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL REFERENCES events(id),
    buyers_requested INT NOT NULL,
    attempted_requests INT NOT NULL,
    successful_holds INT NOT NULL,
    conflicts INT NOT NULL,
    errors INT NOT NULL,
    confirmed_bookings INT NOT NULL,
    db_booking_count INT NOT NULL,
    winner_buyer_id UUID NULL,
    winner_checkout_status TEXT NULL,
    ticket_reference TEXT NULL,
    replica_counts TEXT NOT NULL,
    duration_ms BIGINT NOT NULL,
    p95_latency_ms DOUBLE PRECISION NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
