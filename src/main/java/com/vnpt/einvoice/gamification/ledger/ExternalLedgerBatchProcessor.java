package com.vnpt.einvoice.gamification.ledger;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.EventValidation;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.exception.EventPublishException;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Crash-safe pipelined batch processor for {@code app.dedupe.mode=external-ledger}.
 *
 * <p>Consumes {@code invoice-events} directly in batches with zero local RocksDB state,
 * executes pipelined {@code CLAIM} checks in 1 Redis RTT, coalesces newly/recoverably claimed
 * events per {@code (windowStart, companyId)}, awaits {@code company-reward-deltas} broker
 * {@code acks=all} durability, and ONLY then calls {@link DedupeLedger#markEmittedBatch}.
 */
@Component
@ConditionalOnExpression("${app.roles.streams-enabled:true} and '${app.dedupe.mode:streams-rocksdb}' == 'external-ledger'")
public class ExternalLedgerBatchProcessor {

    private static final Logger log = LoggerFactory.getLogger(ExternalLedgerBatchProcessor.class);
    private static final long POINTS_PER_INVOICE = 10L;
    private static final String DLT_REASON_HEADER = "x-dlt-reason";
    private static final byte[] INVALID_REASON = "INVALID_INVOICE_EVENT".getBytes(StandardCharsets.UTF_8);
    private static final byte[] EXPIRED_REASON = "EXPIRED_INVOICE_TIMESTAMP".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FUTURE_SKEW_REASON = "FUTURE_TIMESTAMP_SKEW".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CONFLICT_REASON = "INVOICE_COMPANY_CONFLICT".getBytes(StandardCharsets.UTF_8);

    private final DedupeLedger externalLedger;
    private final KafkaTemplate<String, CompanyRewardDelta> deltaKafkaTemplate;
    private final KafkaTemplate<String, InvoiceIssuedEvent> invoiceDltKafkaTemplate;
    private final RewardMetrics metrics;
    private final String deltaTopic;
    private final String dltTopic;
    private final long retentionMs;
    private final long maxFutureSkewMs;
    private final long claimLeaseMs;
    private final long windowMs;
    private final long ackTimeoutMs;

    @Autowired
    public ExternalLedgerBatchProcessor(
            DedupeLedger externalLedger,
            KafkaTemplate<String, CompanyRewardDelta> deltaKafkaTemplate,
            KafkaTemplate<String, InvoiceIssuedEvent> invoiceDltKafkaTemplate,
            RewardMetrics metrics,
            @Value("${app.kafka.delta-topic}") String deltaTopic,
            @Value("${app.kafka.dlt-topic}") String dltTopic,
            @Value("${app.dedupe.retention-ms:86400000}") long retentionMs,
            @Value("${app.dedupe.max-future-skew-ms:300000}") long maxFutureSkewMs,
            @Value("${app.dedupe.claim-lease-ms:5000}") long claimLeaseMs,
            @Value("${app.window.size-ms:500}") long windowMs,
            @Value("${app.ingest.ack-timeout-ms:5000}") long ackTimeoutMs
    ) {
        this.externalLedger = externalLedger;
        this.deltaKafkaTemplate = deltaKafkaTemplate;
        this.invoiceDltKafkaTemplate = invoiceDltKafkaTemplate;
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
        this.deltaTopic = deltaTopic;
        this.dltTopic = dltTopic;
        this.retentionMs = Math.max(1_000L, retentionMs);
        this.maxFutureSkewMs = Math.max(0L, maxFutureSkewMs);
        this.claimLeaseMs = Math.max(100L, claimLeaseMs);
        this.windowMs = Math.max(10L, windowMs);
        this.ackTimeoutMs = Math.max(500L, ackTimeoutMs);
    }

    @KafkaListener(
            id = "externalLedgerProcessor",
            idIsGroup = false,
            topics = "${app.kafka.topic}",
            containerFactory = "invoiceExternalLedgerContainerFactory",
            batch = "true"
    )
    public void consume(List<ConsumerRecord<String, InvoiceIssuedEvent>> records) {
        if (records.isEmpty()) {
            return;
        }

        long nowMs = System.currentTimeMillis();
        long futureMaxMs = nowMs + maxFutureSkewMs;
        long cutoffMs = Math.max(0L, nowMs - retentionMs);

        List<ConsumerRecord<String, InvoiceIssuedEvent>> validRecords = new ArrayList<>(records.size());
        List<DedupeLedger.ClaimRequest> claimRequests = new ArrayList<>(records.size());
        List<CompletableFuture<?>> dltFutures = new ArrayList<>();

        for (ConsumerRecord<String, InvoiceIssuedEvent> record : records) {
            if (!EventValidation.isValidInvoiceEvent(record.key(), record.value())) {
                metrics.recordInvalidEvent();
                dltFutures.add(sendToDlt(record, INVALID_REASON));
                continue;
            }
            long ts = record.timestamp();
            if (ts > futureMaxMs) {
                metrics.recordDedupeFutureSkew();
                log.warn("Future-skewed invoice rejected in external-ledger mode: invoiceId={} eventTs={} nowMs={}",
                        record.key(), ts, nowMs);
                dltFutures.add(sendToDlt(record, FUTURE_SKEW_REASON));
                continue;
            }
            if (ts < 0L || ts < cutoffMs) {
                metrics.recordDedupeExpired();
                log.warn("Expired invoice rejected in external-ledger mode: invoiceId={} eventTs={} cutoffMs={}",
                        record.key(), ts, cutoffMs);
                dltFutures.add(sendToDlt(record, EXPIRED_REASON));
                continue;
            }
            String sourceId = record.partition() + ":" + record.offset();
            validRecords.add(record);
            claimRequests.add(new DedupeLedger.ClaimRequest(
                    record.key(),
                    record.value().companyId(),
                    sourceId,
                    Instant.ofEpochMilli(ts)
            ));
        }

        if (validRecords.isEmpty()) {
            awaitFutures(dltFutures, "DLT publish failed");
            return;
        }

        Duration ttl = Duration.ofMillis(retentionMs);
        List<DedupeLedger.ClaimResult> results = new ArrayList<>(externalLedger.claimBatch(claimRequests, ttl));
        resolveInFlightClaimsOrThrow(claimRequests, results, ttl);

        List<DedupeLedger.EmitRequest> emitRequests = new ArrayList<>(validRecords.size());
        Map<CoalesceKey, WindowGroup> coalesced = new LinkedHashMap<>();

        for (int i = 0; i < validRecords.size(); i++) {
            ConsumerRecord<String, InvoiceIssuedEvent> record = validRecords.get(i);
            DedupeLedger.ClaimRequest req = claimRequests.get(i);
            DedupeLedger.ClaimResult result = results.get(i);

            switch (result.status()) {
                case CLAIMED_NEW -> {
                    metrics.recordDedupeUnique();
                    accumulateForEmit(record, req, false, emitRequests, coalesced);
                }
                case RECOVERABLE_CLAIMED_UNEMITTED -> {
                    metrics.recordDedupeLedgerRecovered();
                    accumulateForEmit(record, req, true, emitRequests, coalesced);
                }
                case DUPLICATE_EMITTED -> metrics.recordDedupeDuplicate();
                case CONFLICT -> {
                    metrics.recordDedupeConflict();
                    log.warn("Invoice conflict rejected by external ledger: invoiceId={} existingCompany={} incomingCompany={}",
                            req.invoiceId(), result.existingCompanyId(), req.companyId());
                    dltFutures.add(sendToDlt(record, CONFLICT_REASON));
                }
                case IN_FLIGHT_CLAIMED_BY_OTHER -> throw new IllegalStateException(
                        "Unexpected unresolved IN_FLIGHT_CLAIMED_BY_OTHER for invoiceId=" + req.invoiceId());
            }
        }

        awaitFutures(dltFutures, "DLT publish failed");

        if (coalesced.isEmpty()) {
            return;
        }

        List<CompletableFuture<SendResult<String, CompanyRewardDelta>>> deltaFutures =
                new ArrayList<>(coalesced.size());
        List<WindowGroup> groups = new ArrayList<>(coalesced.size());

        for (Map.Entry<CoalesceKey, WindowGroup> entry : coalesced.entrySet()) {
            CoalesceKey key = entry.getKey();
            WindowGroup group = entry.getValue();
            String deltaId = "ext:" + key.partition() + ":" + key.windowStart() + ":"
                    + key.companyId() + ":" + group.minOffset + ":" + group.maxOffset;
            Instant startInstant = Instant.ofEpochMilli(key.windowStart());
            Instant endInstant = Instant.ofEpochMilli(key.windowStart() + windowMs);
            CompanyRewardDelta delta = new CompanyRewardDelta(
                    deltaId,
                    key.companyId(),
                    group.points,
                    startInstant,
                    endInstant,
                    CompanyRewardDelta.SCHEMA_VERSION
            );
            deltaFutures.add(deltaKafkaTemplate.send(deltaTopic, key.companyId(), delta));
            groups.add(group);
        }

        // Durability invariant (P0-1): wait for broker acks=all BEFORE promoting CLAIMED -> EMITTED.
        awaitFutures(deltaFutures, "Kafka company-reward-deltas ack failed");
        for (WindowGroup group : groups) {
            metrics.recordWindowEmitted(group.points);
        }
        externalLedger.markEmittedBatch(emitRequests, Instant.now());
    }

    private void resolveInFlightClaimsOrThrow(
            List<DedupeLedger.ClaimRequest> claimRequests,
            List<DedupeLedger.ClaimResult> results,
            Duration ttl
    ) {
        List<Integer> inFlightIndices = new ArrayList<>();
        for (int i = 0; i < results.size(); i++) {
            if (results.get(i).status() == DedupeLedger.ClaimStatus.IN_FLIGHT_CLAIMED_BY_OTHER) {
                inFlightIndices.add(i);
            }
        }
        if (inFlightIndices.isEmpty()) {
            return;
        }

        long backoffMs = Math.min(claimLeaseMs, 150L);
        try {
            Thread.sleep(backoffMs);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting on in-flight ledger claim lease", ex);
        }

        List<DedupeLedger.ClaimRequest> retryRequests = new ArrayList<>(inFlightIndices.size());
        for (int idx : inFlightIndices) {
            retryRequests.add(claimRequests.get(idx));
        }
        List<DedupeLedger.ClaimResult> retriedResults = externalLedger.claimBatch(retryRequests, ttl);
        for (int j = 0; j < inFlightIndices.size(); j++) {
            int originalIdx = inFlightIndices.get(j);
            DedupeLedger.ClaimResult retried = retriedResults.get(j);
            results.set(originalIdx, retried);
            if (retried.status() == DedupeLedger.ClaimStatus.IN_FLIGHT_CLAIMED_BY_OTHER) {
                throw new IllegalStateException("Invoice " + claimRequests.get(originalIdx).invoiceId()
                        + " is currently claimed in-flight by another consumer; retrying without committing offset");
            }
        }
    }

    private void accumulateForEmit(
            ConsumerRecord<String, InvoiceIssuedEvent> record,
            DedupeLedger.ClaimRequest req,
            boolean recoverable,
            List<DedupeLedger.EmitRequest> emitRequests,
            Map<CoalesceKey, WindowGroup> coalesced
    ) {
        emitRequests.add(new DedupeLedger.EmitRequest(req.invoiceId(), req.sourceId()));
        long windowStart = Math.floorDiv(record.timestamp(), windowMs) * windowMs;
        CoalesceKey key = new CoalesceKey(recoverable, record.partition(), windowStart, req.companyId());
        WindowGroup group = coalesced.get(key);
        if (group == null) {
            coalesced.put(key, new WindowGroup(record.offset(), POINTS_PER_INVOICE));
        } else {
            group.add(record.offset(), POINTS_PER_INVOICE);
        }
    }

    private CompletableFuture<SendResult<String, InvoiceIssuedEvent>> sendToDlt(
            ConsumerRecord<String, InvoiceIssuedEvent> record,
            byte[] reason
    ) {
        RecordHeaders headers = new RecordHeaders(record.headers());
        headers.remove(DLT_REASON_HEADER);
        headers.add(DLT_REASON_HEADER, reason);
        Long ts = record.timestamp() >= 0L ? record.timestamp() : null;
        return invoiceDltKafkaTemplate.send(
                new ProducerRecord<>(dltTopic, null, ts, record.key(), record.value(), headers));
    }

    private void awaitFutures(List<? extends CompletableFuture<?>> futures, String errorMessage) {
        if (futures.isEmpty()) {
            return;
        }
        try {
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                    .get(ackTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new EventPublishException(errorMessage + " (interrupted)", ex);
        } catch (TimeoutException | ExecutionException ex) {
            throw new EventPublishException(errorMessage, ex);
        }
    }

    private record CoalesceKey(boolean recoverable, int partition, long windowStart, String companyId) {
    }

    private static final class WindowGroup {
        long minOffset;
        long maxOffset;
        long points;

        WindowGroup(long initialOffset, long initialPoints) {
            this.minOffset = initialOffset;
            this.maxOffset = initialOffset;
            this.points = initialPoints;
        }

        void add(long offset, long addPoints) {
            if (offset < minOffset) {
                minOffset = offset;
            }
            if (offset > maxOffset) {
                maxOffset = offset;
            }
            points += addPoints;
        }
    }
}
