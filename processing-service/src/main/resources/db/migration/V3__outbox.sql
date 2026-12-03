-- Transactional outbox: written in the same transaction as the business change, shipped to Kafka by OutboxRelay.
CREATE TABLE outbox_events (
    id             uuid PRIMARY KEY,
    topic          varchar(200) NOT NULL,
    msg_key        varchar(200) NOT NULL,
    event_type     varchar(100) NOT NULL,
    correlation_id varchar(100) NOT NULL,
    payload        jsonb        NOT NULL,
    created_at     timestamptz  NOT NULL DEFAULT now(),
    published_at   timestamptz,
    attempts       int          NOT NULL DEFAULT 0,
    last_error     text
);

CREATE INDEX ix_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;
