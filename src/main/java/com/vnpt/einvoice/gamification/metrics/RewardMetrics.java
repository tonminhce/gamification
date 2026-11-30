package com.vnpt.einvoice.gamification.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Centralized pipeline metrics covering REST ingress, downstream backpressure,
 * Streams deduplication, window aggregation, Redis leaderboard projection,
 * authoritative reward ledger settlement, and DR snapshots.
 */
@Component
public class RewardMetrics {

    private final Counter invoicesAccepted;
    private final Counter invoicesPublished;
    private final Counter invoicesPublishFailed;
    private final Counter invoicesRejectedOverload;
    private final Counter invoicesRejectedLag;
    private final Counter circuitBreakerRejected;
    private final Timer publishLatency;

    private final Counter dedupeUnique;
    private final Counter dedupeDuplicate;
    private final Counter dedupeConflict;
    private final Counter dedupeExpired;
    private final Counter dedupeFutureSkew;
    private final Counter invalidEvents;
    private final Counter dedupeLedgerRecovered;
    private final Counter dedupeLedgerEmitLeaseLost;
    private final Counter bloomNegativeSkip;
    private final Counter bloomHit;
    private final Counter bloomSaturated;
    private final Counter bloomWarmupTruncated;

    private final Counter windowsEmitted;
    private final Counter windowPointsEmitted;

    private final Counter projectorBatches;
    private final Counter projectorDeltasApplied;
    private final Counter projectorDeltasSkipped;
    private final Counter projectorDeltasInvalid;
    private final Counter projectorFailed;
    private final Timer projectorApplyLatency;
    private final Timer leaderboardReadLatency;

    private final Counter snapshotsCaptured;
    private final Counter snapshotsRebuilt;
    private final Counter reversalsProcessed;
    private final Counter outboxEnqueued;
    private final Counter outboxRelayed;
    private final Counter outboxFailed;
    private final Counter reconciliationRuns;
    private final Counter reconciliationDriftCompanies;
    private final Counter reconciliationRepairedCompanies;

    private final AtomicInteger streamsErrorState = new AtomicInteger(0);
    private final AtomicLong lastSnapshotEpochMs = new AtomicLong(0L);
    private final AtomicLong downstreamConsumerLag = new AtomicLong(0L);
    private final AtomicLong estimatedQueueAgeMs = new AtomicLong(0L);

    public RewardMetrics(MeterRegistry registry) {
        this.invoicesAccepted = registry.counter("gamification.invoice.accepted");
        this.invoicesPublished = registry.counter("gamification.invoice.published");
        this.invoicesPublishFailed = registry.counter("gamification.invoice.publish.failed");
        this.invoicesRejectedOverload = registry.counter("gamification.invoice.rejected.overload");
        this.invoicesRejectedLag = registry.counter("gamification.invoice.rejected.lag");
        this.circuitBreakerRejected = registry.counter("gamification.ingest.circuit.rejected");
        this.publishLatency = Timer.builder("gamification.invoice.publish.latency")
                .publishPercentileHistogram()
                .register(registry);

        this.dedupeUnique = registry.counter("gamification.streams.dedupe.unique");
        this.dedupeDuplicate = registry.counter("gamification.streams.dedupe.duplicate");
        this.dedupeConflict = registry.counter("gamification.streams.dedupe.conflict");
        this.dedupeExpired = registry.counter("gamification.streams.dedupe.expired");
        this.dedupeFutureSkew = registry.counter("gamification.streams.dedupe.future_skew");
        this.invalidEvents = registry.counter("gamification.streams.events.invalid");
        this.dedupeLedgerRecovered = registry.counter("gamification.streams.dedupe.ledger.recovered");
        this.dedupeLedgerEmitLeaseLost = registry.counter("gamification.streams.dedupe.ledger.emit_lease_lost");
        this.bloomNegativeSkip = registry.counter("gamification.streams.dedupe.bloom_skip");
        this.bloomHit = registry.counter("gamification.streams.dedupe.bloom_hit");
        this.bloomSaturated = registry.counter("gamification.streams.dedupe.bloom.saturated");
        this.bloomWarmupTruncated = registry.counter("gamification.streams.dedupe.bloom.warmup_truncated");

        this.windowsEmitted = registry.counter("gamification.streams.window.emitted");
        this.windowPointsEmitted = registry.counter("gamification.streams.window.points");

        this.projectorBatches = registry.counter("gamification.projector.batches");
        this.projectorDeltasApplied = registry.counter("gamification.projector.deltas.applied");
        this.projectorDeltasSkipped = registry.counter("gamification.projector.deltas.skipped");
        this.projectorDeltasInvalid = registry.counter("gamification.projector.deltas.invalid");
        this.projectorFailed = registry.counter("gamification.projector.failed");
        this.projectorApplyLatency = Timer.builder("gamification.projector.apply.latency")
                .publishPercentileHistogram()
                .register(registry);
        this.leaderboardReadLatency = Timer.builder("gamification.leaderboard.read.latency")
                .publishPercentileHistogram()
                .register(registry);

        this.snapshotsCaptured = registry.counter("gamification.snapshot.captured");
        this.snapshotsRebuilt = registry.counter("gamification.snapshot.rebuilt");
        this.reversalsProcessed = registry.counter("gamification.ledger.reversals");
        this.outboxEnqueued = registry.counter("gamification.outbox.enqueued");
        this.outboxRelayed = registry.counter("gamification.outbox.relayed");
        this.outboxFailed = registry.counter("gamification.outbox.failed");
        this.reconciliationRuns = registry.counter("gamification.reconciliation.runs");
        this.reconciliationDriftCompanies = registry.counter("gamification.reconciliation.drift.companies");
        this.reconciliationRepairedCompanies = registry.counter("gamification.reconciliation.repaired.companies");

        Gauge.builder("gamification.streams.error", streamsErrorState, AtomicInteger::get)
                .register(registry);
        Gauge.builder("gamification.snapshot.age.seconds", this, RewardMetrics::computeSnapshotAgeSeconds)
                .register(registry);
        Gauge.builder("gamification.snapshot.missing", this, RewardMetrics::computeSnapshotMissing)
                .register(registry);
        Gauge.builder("gamification.ingest.lag.total", downstreamConsumerLag, AtomicLong::get)
                .register(registry);
        Gauge.builder("gamification.ingest.queue_age.ms", estimatedQueueAgeMs, AtomicLong::get)
                .register(registry);
    }

    public static RewardMetrics noop() {
        return new RewardMetrics(new SimpleMeterRegistry());
    }

    private double computeSnapshotAgeSeconds() {
        long capturedAtMs = lastSnapshotEpochMs.get();
        if (capturedAtMs <= 0L) {
            return 0.0;
        }
        return Math.max(0.0, (System.currentTimeMillis() - capturedAtMs) / 1000.0);
    }

    private double computeSnapshotMissing() {
        return lastSnapshotEpochMs.get() == 0L ? 1.0 : 0.0;
    }

    public void recordAccepted(int count) {
        invoicesAccepted.increment(count);
    }

    public void recordPublished(long elapsedNanos) {
        invoicesPublished.increment();
        publishLatency.record(elapsedNanos, TimeUnit.NANOSECONDS);
    }

    public void recordBatchPublished(int count, long elapsedNanos) {
        invoicesPublished.increment(count);
        publishLatency.record(elapsedNanos, TimeUnit.NANOSECONDS);
    }

    public void recordPublishFailed() {
        invoicesPublishFailed.increment();
    }

    public void recordPublishFailed(int count) {
        if (count > 0) {
            invoicesPublishFailed.increment(count);
        }
    }

    public void recordRejectedOverload(int count) {
        invoicesRejectedOverload.increment(count);
    }

    public void recordRejectedLag(int count) {
        if (count > 0) {
            invoicesRejectedLag.increment(count);
        }
    }

    public void updateDownstreamLag(long totalLag, long queueAgeMs) {
        downstreamConsumerLag.set(Math.max(0L, totalLag));
        estimatedQueueAgeMs.set(Math.max(0L, queueAgeMs));
    }

    public void recordCircuitRejected(int count) {
        circuitBreakerRejected.increment(count);
    }

    public void recordDedupeUnique() {
        dedupeUnique.increment();
    }

    public void recordDedupeLedgerRecovered() {
        dedupeLedgerRecovered.increment();
    }

    public void recordDedupeLedgerEmitLeaseLost() {
        dedupeLedgerEmitLeaseLost.increment();
    }

    public void recordDedupeDuplicate() {
        dedupeDuplicate.increment();
    }

    public void recordDedupeConflict() {
        dedupeConflict.increment();
    }

    public void recordDedupeExpired() {
        dedupeExpired.increment();
    }

    public void recordDedupeFutureSkew() {
        dedupeFutureSkew.increment();
    }

    public void recordInvalidEvent() {
        invalidEvents.increment();
    }

    public void recordBloomNegativeSkip() {
        bloomNegativeSkip.increment();
    }

    public void recordBloomHit() {
        bloomHit.increment();
    }

    public void recordDedupeBloomSaturated() {
        bloomSaturated.increment();
    }

    public void recordDedupeBloomWarmupTruncated() {
        bloomWarmupTruncated.increment();
    }

    public void recordWindowEmitted(long points) {
        windowsEmitted.increment();
        windowPointsEmitted.increment(points);
    }

    public void recordProjectorBatch(int totalDeltas, int appliedDeltas, long elapsedNanos) {
        projectorBatches.increment();
        projectorDeltasApplied.increment(appliedDeltas);
        int skipped = Math.max(0, totalDeltas - appliedDeltas);
        if (skipped > 0) {
            projectorDeltasSkipped.increment(skipped);
        }
        projectorApplyLatency.record(elapsedNanos, TimeUnit.NANOSECONDS);
    }

    public void recordDeltaInvalid() {
        projectorDeltasInvalid.increment();
    }

    public void recordProjectorFailed() {
        projectorFailed.increment();
    }

    public void recordLeaderboardRead(long elapsedNanos) {
        leaderboardReadLatency.record(elapsedNanos, TimeUnit.NANOSECONDS);
    }

    public void setStreamsError(boolean error) {
        streamsErrorState.set(error ? 1 : 0);
    }

    public void updateLastSnapshotTime(Instant capturedAt) {
        if (capturedAt != null) {
            lastSnapshotEpochMs.set(capturedAt.toEpochMilli());
        }
    }

    public void recordSnapshotCaptured() {
        snapshotsCaptured.increment();
        lastSnapshotEpochMs.set(System.currentTimeMillis());
    }

    public void recordSnapshotRebuilt() {
        snapshotsRebuilt.increment();
    }

    public void recordReversalProcessed() {
        reversalsProcessed.increment();
    }

    public void recordOutboxEnqueued(int count) {
        if (count > 0) {
            outboxEnqueued.increment(count);
        }
    }

    public void recordOutboxRelayed(int count) {
        if (count > 0) {
            outboxRelayed.increment(count);
        }
    }

    public void recordOutboxFailed(int count) {
        if (count > 0) {
            outboxFailed.increment(count);
        }
    }

    public void recordReconciliationRun(int driftedCompanies, int repairedCompanies) {
        reconciliationRuns.increment();
        if (driftedCompanies > 0) {
            reconciliationDriftCompanies.increment(driftedCompanies);
        }
        if (repairedCompanies > 0) {
            reconciliationRepairedCompanies.increment(repairedCompanies);
        }
    }
}
