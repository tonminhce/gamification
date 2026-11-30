package com.vnpt.einvoice.gamification.api;

/**
 * Explicit durability & processing lifecycle states for ingested invoice reward events.
 */
public enum InvoiceDeliveryStatus {
    /** Queued asynchronously in local producer buffer; not yet confirmed durable by Kafka broker. */
    PUBLISHING,
    /** Durably committed to Kafka (acks=all / min.insync.replicas) or transactional outbox. */
    DURABLE,
    /** Deduplicated, settled in authoritative reward ledger / projected to leaderboard. */
    APPLIED,
    /** Delivery or validation failed permanently (routed to DLT or rejected). */
    FAILED
}
