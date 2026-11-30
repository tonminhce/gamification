-- Authoritative PostgreSQL DDL for billing-grade reward ledger, lifetime business idempotency,
-- reward reversals, and transactional outbox / CDC integration with VNPT e-Invoice core DB.

CREATE TABLE IF NOT EXISTS invoice_outbox (
    outbox_id       UUID PRIMARY KEY,
    invoice_id      VARCHAR(64) NOT NULL,
    company_id      VARCHAR(64) NOT NULL,
    event_type      VARCHAR(32) NOT NULL,
    points_delta    BIGINT NOT NULL,
    payload         JSONB NOT NULL,
    status          VARCHAR(16) NOT NULL DEFAULT 'PENDING', -- PENDING | DURABLE | APPLIED | FAILED
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_invoice_outbox_pending
    ON invoice_outbox (created_at)
    WHERE status = 'PENDING';

-- Lifetime business idempotency table (zero TTL expiration)
CREATE TABLE IF NOT EXISTS invoice_award_claims (
    invoice_id      VARCHAR(64) PRIMARY KEY,
    company_id      VARCHAR(64) NOT NULL,
    status          VARCHAR(16) NOT NULL, -- AWARDED | CANCELLED
    net_points      BIGINT NOT NULL,
    last_event_id   VARCHAR(64) NOT NULL,
    awarded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cancelled_at    TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Authoritative company balance used for real billing discount calculations
CREATE TABLE IF NOT EXISTS company_reward_balances (
    company_id      VARCHAR(64) PRIMARY KEY,
    settled_points  BIGINT NOT NULL CHECK (settled_points >= 0),
    version         BIGINT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Immutable append-only audit trail for awards, cancellations, and adjustments
CREATE TABLE IF NOT EXISTS reward_ledger_entries (
    entry_id        VARCHAR(160) PRIMARY KEY,
    company_id      VARCHAR(64) NOT NULL,
    invoice_id      VARCHAR(64),
    entry_type      VARCHAR(16) NOT NULL, -- AWARD | REVERSAL | ADJUSTMENT
    points_delta    BIGINT NOT NULL CHECK (points_delta <> 0),
    balance_after   BIGINT NOT NULL CHECK (balance_after >= 0),
    idempotency_key VARCHAR(160) NOT NULL UNIQUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_reward_ledger_company_created
    ON reward_ledger_entries (company_id, created_at DESC);
