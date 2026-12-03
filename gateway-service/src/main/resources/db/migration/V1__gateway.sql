-- Merchants we accept requests from. The API key is stored only as its SHA-256 hash.
CREATE TABLE merchants (
    id           varchar(64)  PRIMARY KEY,
    name         varchar(200) NOT NULL,
    api_key_hash char(64)     NOT NULL,
    callback_url varchar(500) NOT NULL,
    active       boolean      NOT NULL DEFAULT true,
    created_at   timestamptz  NOT NULL DEFAULT now()
);

-- Every webhook that reached us, as received. (source, external_id) makes retries by the sender idempotent.
CREATE TABLE inbound_events (
    id             uuid         PRIMARY KEY,
    source         varchar(20)  NOT NULL,
    event_type     varchar(100) NOT NULL,
    external_id    varchar(200) NOT NULL,
    correlation_id varchar(100) NOT NULL,
    payload        jsonb        NOT NULL,
    received_at    timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ux_inbound_source_external UNIQUE (source, external_id)
);

-- Demo merchants for docker-compose; both call back to merchant-mock.
INSERT INTO merchants (id, name, api_key_hash, callback_url) VALUES
    ('merchant-1', 'Demo Casino',  encode(sha256('demo-key-1'::bytea), 'hex'), 'http://merchant-mock:8080/webhooks'),
    ('merchant-2', 'Demo Sports',  encode(sha256('demo-key-2'::bytea), 'hex'), 'http://merchant-mock:8080/webhooks');
