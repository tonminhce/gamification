-- Production Stage 3 external LWT + lifetime authoritative ledger schema for ScyllaDB / Apache Cassandra.
-- Partition key is stable invoice_id so Kafka topic partition scaling (64 -> 128+)
-- never loses deduplication history.

CREATE KEYSPACE IF NOT EXISTS einvoice_dedupe
WITH replication = {
    'class': 'NetworkTopologyStrategy',
    'datacenter1': 3
};

-- Short-lived in-flight CAS state machine for external-ledger mode (24h operational state).
-- Uses LeveledCompactionStrategy (LCS) because CLAIMED -> EMITTED mutates rows in place.
CREATE TABLE IF NOT EXISTS einvoice_dedupe.invoice_claims (
    invoice_id text,
    company_id text,
    state text,         -- CLAIMED | EMITTED
    source_id text,     -- fenced owner token: instanceId:partition:offset
    delta_id text,
    claimed_at timestamp,
    emitted_at timestamp,
    PRIMARY KEY ((invoice_id))
) WITH compaction = {
    'class': 'LeveledCompactionStrategy'
}
AND default_time_to_live = 86400
AND gc_grace_seconds = 3600;

-- Immutable batch emission manifest (written before Kafka produce, never mutated).
CREATE TABLE IF NOT EXISTS einvoice_dedupe.delta_manifests (
    delta_id text PRIMARY KEY,
    company_id text,
    delta_points bigint,
    window_start_ms bigint,
    invoice_count int,
    created_at timestamp
) WITH compaction = {
    'class': 'TimeWindowCompactionStrategy',
    'compaction_window_unit': 'DAYS',
    'compaction_window_size': 1
}
AND default_time_to_live = 172800
AND gc_grace_seconds = 3600;

-- Lifetime business idempotency table (NO TTL) supporting issuance & cancellation reversals.
CREATE TABLE IF NOT EXISTS einvoice_dedupe.invoice_lifetime_awards (
    invoice_id text PRIMARY KEY,
    company_id text,
    status text,        -- AWARDED | CANCELLED
    net_points bigint,
    last_event_id text,
    updated_at timestamp
) WITH compaction = {
    'class': 'LeveledCompactionStrategy'
};

-- Immutable audit trail of settled deltas and reversals per company.
CREATE TABLE IF NOT EXISTS einvoice_dedupe.company_reward_audit (
    company_id text,
    occurred_at timestamp,
    delta_id text,
    entry_type text,    -- AWARD | REVERSAL | ADJUSTMENT
    points_delta bigint,
    PRIMARY KEY ((company_id), occurred_at, delta_id)
) WITH CLUSTERING ORDER BY (occurred_at DESC, delta_id ASC)
AND compaction = {
    'class': 'TimeWindowCompactionStrategy',
    'compaction_window_unit': 'DAYS',
    'compaction_window_size': 7
};
