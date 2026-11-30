-- Authoritative PostgreSQL DDL for distributed billing-grade reward ledger,
-- invoice lifecycle state machine (version + business transaction IDs), batch settlement
-- idempotency, external-ledger manifest recovery, and transactional outbox / CDC.

CREATE TABLE IF NOT EXISTS invoice_outbox (
    outbox_id       VARCHAR(64) PRIMARY KEY,
    invoice_id      VARCHAR(64) NOT NULL,
    company_id      VARCHAR(64) NOT NULL,
    event_type      VARCHAR(32) NOT NULL,
    points_delta    BIGINT NOT NULL,
    payload         TEXT NOT NULL,
    status          VARCHAR(16) NOT NULL DEFAULT 'PENDING', -- PENDING | DURABLE | APPLIED | FAILED
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_invoice_outbox_pending
    ON invoice_outbox (created_at)
    WHERE status = 'PENDING';

-- Authoritative invoice lifecycle state (zero TTL, ordered version + net points + applied tx log)
CREATE TABLE IF NOT EXISTS invoice_award_claims (
    invoice_id      VARCHAR(64) PRIMARY KEY,
    company_id      VARCHAR(64) NOT NULL,
    status          VARCHAR(16) NOT NULL, -- ISSUED / AWARDED | CANCELLED
    net_points      BIGINT NOT NULL CHECK (net_points >= 0),
    version         BIGINT NOT NULL DEFAULT 1,
    applied_tx_ids  TEXT NOT NULL DEFAULT '',
    last_tx_id      VARCHAR(64) NOT NULL DEFAULT '',
    last_event_id   VARCHAR(64) NOT NULL,
    awarded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cancelled_at    TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Durable delta idempotency barrier supporting single-transaction batch settlement
CREATE TABLE IF NOT EXISTS settled_delta_ids (
    delta_id        VARCHAR(160) PRIMARY KEY,
    company_id      VARCHAR(64) NOT NULL,
    delta_points    BIGINT NOT NULL,
    settled_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Durable cross-store recovery manifests for Mode C external-ledger crash closure
CREATE TABLE IF NOT EXISTS pending_emit_manifests (
    delta_id        VARCHAR(160) PRIMARY KEY,
    company_id      VARCHAR(64) NOT NULL,
    delta_points    BIGINT NOT NULL,
    window_start_ms BIGINT NOT NULL,
    payload         TEXT NOT NULL,
    status          VARCHAR(16) NOT NULL DEFAULT 'PENDING', -- PENDING | COMMITTED
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    committed_at    TIMESTAMPTZ
);

-- Shared distributed company balance used by Read API & Projector pods for billing discounts
CREATE TABLE IF NOT EXISTS company_reward_balances (
    company_id      VARCHAR(64) PRIMARY KEY,
    settled_points  BIGINT NOT NULL CHECK (settled_points >= 0),
    version         BIGINT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Immutable append-only audit trail for awards, reversals, and adjustments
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
