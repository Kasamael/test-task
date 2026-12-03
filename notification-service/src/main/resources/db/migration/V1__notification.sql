-- One row per merchant webhook to deliver. id = the Kafka event id, so a redelivered event is not queued twice.
CREATE TABLE webhook_deliveries (
    id               uuid         PRIMARY KEY,
    payment_id       uuid         NOT NULL,
    merchant_id      varchar(64)  NOT NULL,
    event_type       varchar(40)  NOT NULL,
    sequence         int          NOT NULL,
    callback_url     varchar(500) NOT NULL,
    payload          jsonb        NOT NULL,
    correlation_id   varchar(100) NOT NULL,
    status           varchar(20)  NOT NULL DEFAULT 'PENDING',
    attempts         int          NOT NULL DEFAULT 0,
    next_attempt_at  timestamptz  NOT NULL DEFAULT now(),
    locked_until     timestamptz,
    last_error       text,
    last_http_status int,
    created_at       timestamptz  NOT NULL DEFAULT now(),
    delivered_at     timestamptz,
    CONSTRAINT ck_deliveries_status CHECK (status IN ('PENDING', 'IN_PROGRESS', 'RETRY', 'DELIVERED', 'FAILED')),
    CONSTRAINT ux_deliveries_payment_seq UNIQUE (payment_id, sequence)
);

CREATE INDEX ix_deliveries_due   ON webhook_deliveries (next_attempt_at) WHERE status IN ('PENDING', 'RETRY');
CREATE INDEX ix_deliveries_stuck ON webhook_deliveries (locked_until)    WHERE status = 'IN_PROGRESS';
