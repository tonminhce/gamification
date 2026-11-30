package com.vnpt.einvoice.gamification.event;

import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Deterministic finite-state machine governing invoice reward lifecycles across Kafka Streams,
 * external LWT ledger processing, and authoritative settlement storage.
 *
 * <p>Resolves non-commutative ordering hazards when cancellation arrives before issuance (recording
 * a zero-point {@code CANCELLED} tombstone so late issuance yields {@code 0} delta), enforces
 * monotonic invoice versions and stable business transaction IDs, and ensures cancellation reverses
 * the exact accumulated {@code netPoints} (including prior positive/negative adjustments).
 */
public final class InvoiceLifecycleMachine {

    private static final int MAX_TRACKED_TX_IDS = 64;
    private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();

    private InvoiceLifecycleMachine() {
    }

    public enum LifecycleStatus {
        ISSUED,
        CANCELLED
    }

    public enum TransitionOutcome {
        AWARDED,
        ADJUSTED,
        CANCELLED,
        DUPLICATE,
        STALE_VERSION,
        NOOP_AFTER_CANCEL,
        COMPANY_CONFLICT
    }

    public record InvoiceLifecycleState(
            String invoiceId,
            String companyId,
            LifecycleStatus status,
            long version,
            long netPoints,
            List<String> appliedTxIds,
            String lastEventId,
            Instant updatedAt
    ) {
        public boolean hasTx(String txKey) {
            return appliedTxIds != null && appliedTxIds.contains(txKey);
        }

        public InvoiceLifecycleState withAppendedTx(
                LifecycleStatus newStatus,
                long newVersion,
                long newNetPoints,
                String txKey,
                String eventId,
                Instant at
        ) {
            List<String> nextTx = new ArrayList<>(
                    appliedTxIds != null ? Math.min(appliedTxIds.size() + 1, MAX_TRACKED_TX_IDS) : 1);
            if (appliedTxIds != null) {
                int start = Math.max(0, appliedTxIds.size() - (MAX_TRACKED_TX_IDS - 1));
                for (int i = start; i < appliedTxIds.size(); i++) {
                    String item = appliedTxIds.get(i);
                    if (!item.equals(txKey)) {
                        nextTx.add(item);
                    }
                }
            }
            if (txKey != null && !txKey.isBlank()) {
                nextTx.add(txKey);
            }
            return new InvoiceLifecycleState(
                    invoiceId,
                    companyId,
                    newStatus,
                    newVersion,
                    Math.max(0L, newNetPoints),
                    List.copyOf(nextTx),
                    eventId != null ? eventId : "",
                    at != null ? at : Instant.now()
            );
        }
    }

    public record TransitionResult(
            TransitionOutcome outcome,
            InvoiceLifecycleState nextState,
            long emittedDelta,
            boolean stateChanged
    ) {
        public boolean isConflict() {
            return outcome == TransitionOutcome.COMPANY_CONFLICT;
        }
    }

    public static TransitionResult transition(
            InvoiceLifecycleState existing,
            InvoiceIssuedEvent event,
            Instant now
    ) {
        if (event == null) {
            return new TransitionResult(TransitionOutcome.DUPLICATE, existing, 0L, false);
        }
        Instant ts = now != null ? now : (event.occurredAt() != null ? event.occurredAt() : Instant.now());

        if (existing != null && !existing.companyId().equals(event.companyId())) {
            return new TransitionResult(TransitionOutcome.COMPANY_CONFLICT, existing, 0L, false);
        }

        String txKey = event.effectiveTransactionKey();
        if (existing != null && existing.hasTx(txKey)) {
            return new TransitionResult(TransitionOutcome.DUPLICATE, existing, 0L, false);
        }

        Long incomingVer = event.invoiceVersion();
        if (existing != null && incomingVer != null && incomingVer <= existing.version()) {
            return new TransitionResult(TransitionOutcome.STALE_VERSION, existing, 0L, false);
        }

        String type = event.eventType();
        if (InvoiceIssuedEvent.TYPE.equals(type)) {
            long award = Math.max(0L, event.effectivePointsDelta());
            if (existing == null) {
                long ver = incomingVer != null ? incomingVer : 1L;
                InvoiceLifecycleState next = new InvoiceLifecycleState(
                        event.invoiceId(),
                        event.companyId(),
                        LifecycleStatus.ISSUED,
                        ver,
                        award,
                        List.of(txKey),
                        nonNullEventId(event),
                        ts
                );
                return new TransitionResult(TransitionOutcome.AWARDED, next, award, true);
            }
            if (existing.status() == LifecycleStatus.CANCELLED) {
                // Cancellation arrived out-of-order before issuance: stay CANCELLED with netPoints=0.
                long ver = incomingVer != null ? Math.max(existing.version(), incomingVer) : existing.version();
                InvoiceLifecycleState next = existing.withAppendedTx(
                        LifecycleStatus.CANCELLED,
                        ver,
                        0L,
                        txKey,
                        nonNullEventId(event),
                        ts
                );
                return new TransitionResult(TransitionOutcome.NOOP_AFTER_CANCEL, next, 0L, true);
            }
            return new TransitionResult(TransitionOutcome.DUPLICATE, existing, 0L, false);
        }

        if (InvoiceIssuedEvent.ADJUSTED_TYPE.equals(type)) {
            if (existing != null && existing.status() == LifecycleStatus.CANCELLED) {
                long ver = incomingVer != null ? Math.max(existing.version(), incomingVer) : existing.version();
                InvoiceLifecycleState next = existing.withAppendedTx(
                        LifecycleStatus.CANCELLED,
                        ver,
                        0L,
                        txKey,
                        nonNullEventId(event),
                        ts
                );
                return new TransitionResult(TransitionOutcome.NOOP_AFTER_CANCEL, next, 0L, true);
            }
            long prevNet = existing != null ? existing.netPoints() : 0L;
            long nextNet = Math.max(0L, prevNet + event.effectivePointsDelta());
            long delta = nextNet - prevNet;
            long nextVer = incomingVer != null ? incomingVer : (existing != null ? existing.version() + 1L : 1L);
            InvoiceLifecycleState base = existing != null
                    ? existing
                    : new InvoiceLifecycleState(event.invoiceId(), event.companyId(), LifecycleStatus.ISSUED, 0L, 0L, List.of(), "", ts);
            InvoiceLifecycleState next = base.withAppendedTx(
                    LifecycleStatus.ISSUED,
                    nextVer,
                    nextNet,
                    txKey,
                    nonNullEventId(event),
                    ts
            );
            return new TransitionResult(TransitionOutcome.ADJUSTED, next, delta, true);
        }

        if (InvoiceIssuedEvent.CANCELLED_TYPE.equals(type)) {
            if (existing == null) {
                // Cancellation arrived first: persist CANCELLED tombstone with zero netPoints so later issuance is suppressed.
                long ver = incomingVer != null ? incomingVer : 1L;
                InvoiceLifecycleState tombstone = new InvoiceLifecycleState(
                        event.invoiceId(),
                        event.companyId(),
                        LifecycleStatus.CANCELLED,
                        ver,
                        0L,
                        List.of(txKey),
                        nonNullEventId(event),
                        ts
                );
                return new TransitionResult(TransitionOutcome.CANCELLED, tombstone, 0L, true);
            }
            if (existing.status() == LifecycleStatus.CANCELLED) {
                return new TransitionResult(TransitionOutcome.DUPLICATE, existing, 0L, false);
            }
            long prevNet = existing.netPoints();
            long delta = -prevNet;
            long nextVer = incomingVer != null ? incomingVer : existing.version() + 1L;
            InvoiceLifecycleState cancelled = existing.withAppendedTx(
                    LifecycleStatus.CANCELLED,
                    nextVer,
                    0L,
                    txKey,
                    nonNullEventId(event),
                    ts
            );
            return new TransitionResult(TransitionOutcome.CANCELLED, cancelled, delta, true);
        }

        return new TransitionResult(TransitionOutcome.DUPLICATE, existing, 0L, false);
    }

    public static String serialize(InvoiceLifecycleState state) {
        return JSON_MAPPER.writeValueAsString(state);
    }

    public static InvoiceLifecycleState deserialize(String raw, String fallbackInvoiceId) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.trim();
        if (trimmed.startsWith("{")) {
            return JSON_MAPPER.readValue(trimmed, InvoiceLifecycleState.class);
        }
        // Backward compatibility with legacy plain-companyId entries persisted before lifecycle JSON upgrade.
        return new InvoiceLifecycleState(
                fallbackInvoiceId,
                trimmed,
                LifecycleStatus.ISSUED,
                1L,
                InvoiceIssuedEvent.DEFAULT_AWARD_POINTS,
                List.of("ISSUE"),
                "",
                Instant.EPOCH
        );
    }

    private static String nonNullEventId(InvoiceIssuedEvent event) {
        return event.eventId() != null ? event.eventId() : "";
    }
}
