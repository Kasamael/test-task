-- Pool of our receiving cards. A card serves several pending payments at once, but only with different amounts.
CREATE TABLE cards (
    id           bigserial    PRIMARY KEY,
    card_number  varchar(19)  NOT NULL UNIQUE,
    bank_name    varchar(100) NOT NULL,
    active       boolean      NOT NULL DEFAULT true,
    last_used_at timestamptz
);

CREATE TABLE payments (
    id                  uuid          PRIMARY KEY,
    merchant_id         varchar(64)   NOT NULL,
    order_id            varchar(64)   NOT NULL,
    amount              numeric(18,2) NOT NULL,
    currency            char(3)       NOT NULL,
    card_id             bigint        REFERENCES cards (id),
    card_number         varchar(19),
    status              varchar(20)   NOT NULL,
    callback_url        varchar(500)  NOT NULL,
    correlation_id      varchar(100)  NOT NULL,
    bank_transaction_id varchar(100),
    notification_seq    int           NOT NULL DEFAULT 0,
    created_at          timestamptz   NOT NULL DEFAULT now(),
    updated_at          timestamptz   NOT NULL DEFAULT now(),
    expires_at          timestamptz,
    paid_at             timestamptz,
    CONSTRAINT ux_payments_merchant_order UNIQUE (merchant_id, order_id),
    CONSTRAINT ck_payments_status CHECK (status IN ('PENDING', 'PAID', 'EXPIRED', 'REJECTED'))
);

-- The matching rule of the TZ (card + amount) must be unambiguous: one pending payment per card and amount.
CREATE UNIQUE INDEX ux_payments_pending_card_amount ON payments (card_id, amount) WHERE status = 'PENDING';
CREATE INDEX ix_payments_pending_match ON payments (card_number, amount) WHERE status = 'PENDING';
CREATE INDEX ix_payments_pending_expiry ON payments (expires_at) WHERE status = 'PENDING';
CREATE UNIQUE INDEX ux_payments_bank_tx ON payments (bank_transaction_id) WHERE bank_transaction_id IS NOT NULL;

-- Money that arrived with no pending payment to match: kept for manual reconciliation.
CREATE TABLE unmatched_bank_payments (
    id                  uuid          PRIMARY KEY,
    bank_transaction_id varchar(100)  NOT NULL UNIQUE,
    card_number         varchar(19)   NOT NULL,
    amount              numeric(18,2) NOT NULL,
    currency            char(3)       NOT NULL,
    occurred_at         timestamptz   NOT NULL,
    correlation_id      varchar(100)  NOT NULL,
    received_at         timestamptz   NOT NULL DEFAULT now()
);
