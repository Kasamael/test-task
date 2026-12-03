-- Inbox: ids of Kafka events already applied. Inserted in the same transaction as the business change,
-- so a redelivered event is recognised and skipped.
CREATE TABLE processed_events (
    event_id     uuid         NOT NULL,
    consumer     varchar(100) NOT NULL,
    processed_at timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, consumer)
);
