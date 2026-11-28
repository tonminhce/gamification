-- Production Stage 3 external LWT ledger schema for ScyllaDB / Apache Cassandra.
-- Partition key is stable invoice_id so Kafka topic partition scaling (64 -> 128+)
-- never loses deduplication history within the retention TTL window.

CREATE KEYSPACE IF NOT EXISTS einvoice_dedupe
WITH replication = {
    'class': 'NetworkTopologyStrategy',
    'datacenter1': 3
};

-- NOTE ON COMPACTION STRATEGY:
-- Promoting CLAIMED -> EMITTED via UPDATE mutates an existing row, which can create
-- cross-SSTable overlap under TWCS if a claim spans a window boundary. For mutable
-- CLAIMED -> EMITTED LWT updates use LeveledCompactionStrategy (LCS), or switch to an
-- append-only immutable model (separate claim/emit rows or INSERT-only log) before using TWCS.
CREATE TABLE IF NOT EXISTS einvoice_dedupe.invoice_claims (
    invoice_id text,
    company_id text,
    state text,         -- CLAIMED | EMITTED
    source_id text,     -- partition:offset or producer idempotency token
    claimed_at timestamp,
    emitted_at timestamp,
    PRIMARY KEY ((invoice_id))
) WITH compaction = {
    'class': 'LeveledCompactionStrategy'
}
AND default_time_to_live = 86400
AND gc_grace_seconds = 3600;

-- Claim new invoice atomically (CAS / Paxos LWT):
-- INSERT INTO einvoice_dedupe.invoice_claims (invoice_id, company_id, state, source_id, claimed_at)
-- VALUES (?, ?, 'CLAIMED', ?, toTimestamp(now())) IF NOT EXISTS;
--
-- Promote CLAIMED -> EMITTED after company-reward-deltas acks=all durability succeeds:
-- UPDATE einvoice_dedupe.invoice_claims SET state = 'EMITTED', emitted_at = toTimestamp(now())
-- WHERE invoice_id = ? IF state = 'CLAIMED' AND source_id = ?;
