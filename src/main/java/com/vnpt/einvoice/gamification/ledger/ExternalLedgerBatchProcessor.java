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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Authoritative crash-safe pipelined batch processor for {@code app.dedupe.mode=external-ledger}.
 *
 * <p>Consumes {@code invoice-events} directly in batches with zero local RocksDB dedupe state,
 * uses a per-processor-instance fencing token ({@code instanceId:partition:offset}) so rebalanced
 * consumers never silently share ownership, deduplicates intra-batch repeats before issuing a
 * 1-RTT pipelined {@code CLAIM} batch, binds deterministic {@code deltaId}s onto {@code CLAIMED}
 * entries, writes immutable {@link DedupeLedger.DeltaManifest} records BEFORE publishing to
 * {@code company-reward-deltas}, awaits broker {@code acks=all} durability, and ONLY then promotes
 * {@code CLAIMED -> EMITTED} (and updates the lifetime {@link AuthoritativeRewardLedger} if enabled).
 */
@Component
@ConditionalOnExpression("${app.roles.streams-enabled:true} and '${app.dedupe.mode:streams-rocksdb}' == 'external-ledger'")
public class ExternalLedgerBatchProcessor {

    private static final Logger log = LoggerFactory.getLogger(ExternalLedgerBatchProcessor.class);
    private static final String DLT_REASON_HEADER = "x-dlt-reason";
    private static final byte[] INVALID_REASON = "INVALID_INVOICE_EVENT".getBytes(StandardCharsets.UTF_8);
    private static final byte[] EXPIRED_REASON = "EXPIRED_INVOICE_TIMESTAMP".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FUTURE_SKEW_REASON = "FUTURE_TIMESTAMP_SKEW".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CONFLICT_REASON = "INVOICE_COMPANY_CONFLICT".getBytes(StandardCharsets.UTF_8);

    private final DedupeLedger externalLedger;
    private final AuthoritativeRewardLedger authoritativeLedger;
    private final boolean lifetimeDedupeEnabled;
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
    private final String processorInstanceId = UUID.randomUUID().toString().substring(0, 12);
    private final AtomicLong rebindSeq = new AtomicLong();

    public ExternalLedgerBatchProcessor(
            DedupeLedger externalLedger,
            KafkaTemplate<String, CompanyRewardDelta> deltaKafkaTemplate,
            KafkaTemplate<String, InvoiceIssuedEvent> invoiceDltKafkaTemplate,
            RewardMetrics metrics,
            String deltaTopic,
            String dltTopic,
            long retentionMs,
            long maxFutureSkewMs,
            long claimLeaseMs,
            long windowMs,
            long ackTimeoutMs
    ) {
        this(
                externalLedger,
                AuthoritativeRewardLedger.noop(),
                false,
                deltaKafkaTemplate,
                invoiceDltKafkaTemplate,
                metrics,
                deltaTopic,
                dltTopic,
                retentionMs,
                maxFutureSkewMs,
                claimLeaseMs,
                windowMs,
                ackTimeoutMs
        );
    }

    @Autowired
    public ExternalLedgerBatchProcessor(
            DedupeLedger externalLedger,
            @Autowired(required = false) AuthoritativeRewardLedger authoritativeLedger,
            @Value("${app.ledger.lifetime-dedupe-enabled:false}") boolean lifetimeDedupeEnabled,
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
        this.authoritativeLedger = authoritativeLedger != null ? authoritativeLedger : AuthoritativeRewardLedger.noop();
        this.lifetimeDedupeEnabled = lifetimeDedupeEnabled && this.authoritativeLedger.isEnabled();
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

        Map<String, Integer> firstIndexByDedupeKey = new LinkedHashMap<>(records.size());
        List<ConsumerRecord<String, InvoiceIssuedEvent>> validUniqueRecords = new ArrayList<>(records.size());
        List<DedupeLedger.ClaimRequest> claimRequests = new ArrayList<>(records.size());
        List<ConsumerRecord<String, InvoiceIssuedEvent>> intraBatchDuplicates = new ArrayList<>();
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

            InvoiceIssuedEvent event = record.value();
            if (lifetimeDedupeEnabled) {
                AuthoritativeRewardLedger.CheckResult check = authoritativeLedger.checkInvoice(
                        event.invoiceId(), event.companyId(), event.isReversalOrAdjustment());
                if (check.status() == AuthoritativeRewardLedger.CheckResultStatus.COMPANY_CONFLICT) {
                    metrics.recordDedupeConflict();
                    dltFutures.add(sendToDlt(record, CONFLICT_REASON));
                    continue;
                }
                if (!event.isReversalOrAdjustment()
                        && (check.status() == AuthoritativeRewardLedger.CheckResultStatus.ALREADY_AWARDED
                        || check.status() == AuthoritativeRewardLedger.CheckResultStatus.ALREADY_CANCELLED)) {
                    metrics.recordDedupeDuplicate();
                    continue;
                }
                if (InvoiceIssuedEvent.CANCELLED_TYPE.equals(event.eventType())
                        && check.status() == AuthoritativeRewardLedger.CheckResultStatus.ALREADY_CANCELLED) {
                    metrics.recordDedupeDuplicate();
                    continue;
                }
            }

            String dedupeKey = event.dedupeKey();
            if (firstIndexByDedupeKey.containsKey(dedupeKey)) {
                intraBatchDuplicates.add(record);
                continue;
            }
            firstIndexByDedupeKey.put(dedupeKey, validUniqueRecords.size());
            validUniqueRecords.add(record);
            String ownerToken = processorInstanceId + ":" + record.partition() + ":" + record.offset();
            claimRequests.add(new DedupeLedger.ClaimRequest(
                    dedupeKey,
                    event.companyId(),
                    ownerToken,
                    Instant.ofEpochMilli(ts)
            ));
        }

        if (validUniqueRecords.isEmpty()) {
            awaitFutures(dltFutures, "DLT publish failed");
            return;
        }

        Duration ttl = Duration.ofMillis(retentionMs);
        List<DedupeLedger.ClaimResult> results = new ArrayList<>(externalLedger.claimBatch(claimRequests, ttl));
        resolveInFlightClaimsOrThrow(claimRequests, results, ttl);

        List<DedupeLedger.EmitRequest> emitRequests = new ArrayList<>(validUniqueRecords.size());
        List<AuthoritativeRewardLedger.InvoiceAwardRecord> lifetimeRecords =
                lifetimeDedupeEnabled ? new ArrayList<>(validUniqueRecords.size()) : List.of();
        List<RecoveredPreboundItem> recoveredWithDeltaId = new ArrayList<>();
        Map<PreboundKey, DeltaSendGroup> preboundGroups = new LinkedHashMap<>();
        Map<CoalesceKey, UnboundWindowGroup> unboundGroups = new LinkedHashMap<>();
        Map<CoalesceKey, UnboundWindowGroup> rebindGroups = new LinkedHashMap<>();

        for (int i = 0; i < validUniqueRecords.size(); i++) {
            ConsumerRecord<String, InvoiceIssuedEvent> record = validUniqueRecords.get(i);
            DedupeLedger.ClaimRequest req = claimRequests.get(i);
            DedupeLedger.ClaimResult result = results.get(i);

            switch (result.status()) {
                case CLAIMED_NEW -> {
                    metrics.recordDedupeUnique();
                    accumulateOrQueue(record, req, result, emitRequests, lifetimeRecords,
                            recoveredWithDeltaId, preboundGroups, unboundGroups);
                }
                case RECOVERABLE_CLAIMED_UNEMITTED -> {
                    metrics.recordDedupeLedgerRecovered();
                    accumulateOrQueue(record, req, result, emitRequests, lifetimeRecords,
                            recoveredWithDeltaId, preboundGroups, unboundGroups);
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

        for (ConsumerRecord<String, InvoiceIssuedEvent> dupRecord : intraBatchDuplicates) {
            int firstIdx = firstIndexByDedupeKey.get(dupRecord.value().dedupeKey());
            DedupeLedger.ClaimRequest firstReq = claimRequests.get(firstIdx);
            DedupeLedger.ClaimResult firstResult = results.get(firstIdx);
            String authoritativeCompany = (firstResult.existingCompanyId() != null && !firstResult.existingCompanyId().isBlank())
                    ? firstResult.existingCompanyId()
                    : firstReq.companyId();
            if (authoritativeCompany.equals(dupRecord.value().companyId())) {
                metrics.recordDedupeDuplicate();
            } else {
                metrics.recordDedupeConflict();
                log.warn("Intra-batch invoice conflict rejected by external ledger: invoiceId={} existingCompany={} incomingCompany={}",
                        dupRecord.key(), authoritativeCompany, dupRecord.value().companyId());
                dltFutures.add(sendToDlt(dupRecord, CONFLICT_REASON));
            }
        }

        awaitFutures(dltFutures, "DLT publish failed");

        if (!recoveredWithDeltaId.isEmpty()) {
            resolveRecoveredWithManifests(recoveredWithDeltaId, preboundGroups, rebindGroups);
        }

        if (preboundGroups.isEmpty() && unboundGroups.isEmpty() && rebindGroups.isEmpty()) {
            return;
        }

        Map<String, DeltaSendGroup> finalSendByDeltaId = buildAndBindDeltaGroups(
                preboundGroups, unboundGroups, rebindGroups);

        List<CompletableFuture<SendResult<String, CompanyRewardDelta>>> deltaFutures =
                new ArrayList<>(finalSendByDeltaId.size());
        List<Long> emittedPoints = new ArrayList<>(finalSendByDeltaId.size());

        for (Map.Entry<String, DeltaSendGroup> entry : finalSendByDeltaId.entrySet()) {
            String deltaId = entry.getKey();
            DeltaSendGroup group = entry.getValue();
            long points = group.effectivePoints();
            if (points == 0L) {
                // Net-zero window (+10 and -10 for same company) skips zero-point delta emission cleanly.
                continue;
            }
            Instant startInstant = Instant.ofEpochMilli(group.windowStart);
            Instant endInstant = Instant.ofEpochMilli(group.windowStart + windowMs);
            CompanyRewardDelta delta = new CompanyRewardDelta(
                    deltaId,
                    group.companyId,
                    points,
                    startInstant,
                    endInstant,
                    CompanyRewardDelta.SCHEMA_VERSION
            );
            deltaFutures.add(deltaKafkaTemplate.send(deltaTopic, group.companyId, delta));
            emittedPoints.add(points);
        }

        // Durability invariant: wait for broker acks=all BEFORE promoting CLAIMED -> EMITTED.
        awaitFutures(deltaFutures, "Kafka company-reward-deltas ack failed");
        for (long points : emittedPoints) {
            metrics.recordWindowEmitted(points);
        }
        Instant emittedAt = Instant.now();
        externalLedger.markEmittedBatch(emitRequests, emittedAt);
        if (lifetimeDedupeEnabled && !lifetimeRecords.isEmpty()) {
            authoritativeLedger.recordCommittedInvoices(lifetimeRecords);
        }
    }

    private void resolveRecoveredWithManifests(
            List<RecoveredPreboundItem> recoveredWithDeltaId,
            Map<PreboundKey, DeltaSendGroup> preboundGroups,
            Map<CoalesceKey, UnboundWindowGroup> rebindGroups
    ) {
        Set<String> manifestLookupIds = new LinkedHashSet<>();
        for (RecoveredPreboundItem item : recoveredWithDeltaId) {
            if (item.storedDeltaPoints() == 0L) {
                manifestLookupIds.add(item.storedDeltaId());
            }
        }
        Map<String, DedupeLedger.DeltaManifest> manifests = manifestLookupIds.isEmpty()
                ? Map.of()
                : externalLedger.getManifests(manifestLookupIds);

        for (RecoveredPreboundItem item : recoveredWithDeltaId) {
            if (item.storedDeltaPoints() != 0L) {
                addPrebound(preboundGroups, item.partition(), item.storedDeltaId(),
                        item.windowStart(), item.companyId(), item.storedDeltaPoints(), item.itemPoints());
                continue;
            }
            DedupeLedger.DeltaManifest manifest = manifests.get(item.storedDeltaId());
            if (manifest != null && manifest.deltaPoints() != 0L) {
                addPrebound(preboundGroups, item.partition(), item.storedDeltaId(),
                        manifest.windowStartMs(), manifest.companyId(), manifest.deltaPoints(), item.itemPoints());
                continue;
            }
            // Missing manifest with deltaPoints == 0 proves the prior worker crashed BEFORE writing manifest and
            // BEFORE sending to Kafka. Rebind safely via REBIND_UNMANIFESTED CAS into a fresh immutable batch!
            CoalesceKey key = new CoalesceKey(item.partition(), item.windowStart(), item.companyId());
            UnboundWindowGroup group = rebindGroups.computeIfAbsent(key, ignored -> new UnboundWindowGroup(item.offset()));
            group.add(item.offset(), item.dedupeKey(), item.sourceId(), item.itemPoints(), item.storedDeltaId());
        }
    }

    private Map<String, DeltaSendGroup> buildAndBindDeltaGroups(
            Map<PreboundKey, DeltaSendGroup> preboundGroups,
            Map<CoalesceKey, UnboundWindowGroup> unboundGroups,
            Map<CoalesceKey, UnboundWindowGroup> rebindGroups
    ) {
        Map<String, DeltaSendGroup> finalSendByDeltaId =
                new LinkedHashMap<>(preboundGroups.size() + unboundGroups.size() + rebindGroups.size());

        for (Map.Entry<PreboundKey, DeltaSendGroup> entry : preboundGroups.entrySet()) {
            DeltaSendGroup group = entry.getValue();
            DeltaSendGroup existing = finalSendByDeltaId.get(entry.getKey().storedDeltaId());
            if (existing == null) {
                finalSendByDeltaId.put(
                        entry.getKey().storedDeltaId(),
                        new DeltaSendGroup(
                                group.windowStart,
                                group.companyId,
                                group.authoritativePoints,
                                group.summedFallbackPoints
                        )
                );
            } else {
                existing.merge(group.authoritativePoints, group.summedFallbackPoints);
            }
        }

        List<DedupeLedger.DeltaManifest> newManifests = new ArrayList<>(unboundGroups.size() + rebindGroups.size());

        if (!unboundGroups.isEmpty()) {
            List<DedupeLedger.BindDeltaRequest> bindRequests = new ArrayList<>();
            Map<CoalesceKey, String> proposedIds = new LinkedHashMap<>(unboundGroups.size());
            Map<CoalesceKey, Long> proposedPointsMap = new LinkedHashMap<>(unboundGroups.size());
            for (Map.Entry<CoalesceKey, UnboundWindowGroup> entry : unboundGroups.entrySet()) {
                CoalesceKey key = entry.getKey();
                UnboundWindowGroup group = entry.getValue();
                String proposedDeltaId = "ext:" + key.partition() + ":" + key.windowStart() + ":"
                        + key.companyId() + ":" + group.minOffset + ":" + group.maxOffset;
                long proposedDeltaPoints = group.totalPoints();
                proposedIds.put(key, proposedDeltaId);
                proposedPointsMap.put(key, proposedDeltaPoints);
                for (BoundItem item : group.items) {
                    // Store deltaPoints=0 on the invoice hash while the immutable manifest carries the authoritative sum.
                    bindRequests.add(new DedupeLedger.BindDeltaRequest(
                            item.invoiceId(),
                            item.sourceId(),
                            proposedDeltaId,
                            0L
                    ));
                }
            }

            Map<String, DedupeLedger.BoundDelta> boundDeltas = externalLedger.bindDeltaBatchWithPoints(bindRequests);
            collectBoundGroupsAndManifests(
                    unboundGroups, proposedIds, proposedPointsMap, boundDeltas, finalSendByDeltaId, newManifests);
        }

        if (!rebindGroups.isEmpty()) {
            List<DedupeLedger.RebindDeltaRequest> rebindRequests = new ArrayList<>();
            Map<CoalesceKey, String> proposedIds = new LinkedHashMap<>(rebindGroups.size());
            Map<CoalesceKey, Long> proposedPointsMap = new LinkedHashMap<>(rebindGroups.size());
            for (Map.Entry<CoalesceKey, UnboundWindowGroup> entry : rebindGroups.entrySet()) {
                CoalesceKey key = entry.getKey();
                UnboundWindowGroup group = entry.getValue();
                String proposedDeltaId = "ext:" + key.partition() + ":" + key.windowStart() + ":"
                        + key.companyId() + ":" + group.minOffset + ":" + group.maxOffset
                        + ":r" + rebindSeq.incrementAndGet();
                long proposedDeltaPoints = group.totalPoints();
                proposedIds.put(key, proposedDeltaId);
                proposedPointsMap.put(key, proposedDeltaPoints);
                for (BoundItem item : group.items) {
                    rebindRequests.add(new DedupeLedger.RebindDeltaRequest(
                            item.invoiceId(),
                            item.sourceId(),
                            item.expectedOldDeltaId(),
                            proposedDeltaId
                    ));
                }
            }

            Map<String, DedupeLedger.BoundDelta> boundDeltas = externalLedger.rebindUnmanifestedBatch(rebindRequests);
            collectBoundGroupsAndManifests(
                    rebindGroups, proposedIds, proposedPointsMap, boundDeltas, finalSendByDeltaId, newManifests);
        }

        if (!newManifests.isEmpty()) {
            Duration manifestTtl = Duration.ofMillis(retentionMs + Math.max(claimLeaseMs * 2L, 3_600_000L));
            externalLedger.putManifests(newManifests, manifestTtl);
        }

        return finalSendByDeltaId;
    }

    private void collectBoundGroupsAndManifests(
            Map<CoalesceKey, UnboundWindowGroup> groups,
            Map<CoalesceKey, String> proposedIds,
            Map<CoalesceKey, Long> proposedPointsMap,
            Map<String, DedupeLedger.BoundDelta> boundDeltas,
            Map<String, DeltaSendGroup> finalSendByDeltaId,
            List<DedupeLedger.DeltaManifest> newManifests
    ) {
        for (Map.Entry<CoalesceKey, UnboundWindowGroup> entry : groups.entrySet()) {
            CoalesceKey key = entry.getKey();
            UnboundWindowGroup group = entry.getValue();
            String proposedDeltaId = proposedIds.get(key);
            long proposedDeltaPoints = proposedPointsMap.get(key);
            boolean allMatchedProposed = true;

            for (BoundItem item : group.items) {
                DedupeLedger.BoundDelta bound = boundDeltas.get(item.invoiceId());
                if (bound != null && !proposedDeltaId.equals(bound.deltaId())) {
                    if (bound.deltaPoints() == 0L) {
                        throw new IllegalStateException("Concurrent deltaId mismatch during BIND_DELTA for invoiceId="
                                + item.invoiceId() + " expected=" + proposedDeltaId + " actual=" + bound.deltaId());
                    }
                    allMatchedProposed = false;
                }
            }

            if (allMatchedProposed) {
                if (proposedDeltaPoints != 0L) {
                    newManifests.add(new DedupeLedger.DeltaManifest(
                            proposedDeltaId,
                            key.companyId(),
                            proposedDeltaPoints,
                            key.windowStart(),
                            group.items.size()
                    ));
                }
                DeltaSendGroup sendGroup = finalSendByDeltaId.get(proposedDeltaId);
                if (sendGroup == null) {
                    finalSendByDeltaId.put(
                            proposedDeltaId,
                            new DeltaSendGroup(key.windowStart(), key.companyId(), proposedDeltaPoints, proposedDeltaPoints)
                    );
                } else {
                    sendGroup.merge(proposedDeltaPoints, proposedDeltaPoints);
                }
                continue;
            }

            for (BoundItem item : group.items) {
                DedupeLedger.BoundDelta bound = boundDeltas.get(item.invoiceId());
                String effectiveDeltaId = bound != null ? bound.deltaId() : proposedDeltaId;
                long effectiveAuthoritativePoints = bound != null && bound.deltaPoints() != 0L
                        ? bound.deltaPoints()
                        : item.points();
                DeltaSendGroup sendGroup = finalSendByDeltaId.get(effectiveDeltaId);
                if (sendGroup == null) {
                    finalSendByDeltaId.put(
                            effectiveDeltaId,
                            new DeltaSendGroup(key.windowStart(), key.companyId(), effectiveAuthoritativePoints, item.points())
                    );
                } else {
                    sendGroup.merge(effectiveAuthoritativePoints, item.points());
                }
            }
        }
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
            releaseNewlyClaimedOnAbort(claimRequests, results);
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
                releaseNewlyClaimedOnAbort(claimRequests, results);
                throw new IllegalStateException("Invoice " + claimRequests.get(originalIdx).invoiceId()
                        + " is currently claimed in-flight by another consumer; retrying without committing offset");
            }
        }
    }

    private void releaseNewlyClaimedOnAbort(
            List<DedupeLedger.ClaimRequest> claimRequests,
            List<DedupeLedger.ClaimResult> results
    ) {
        List<DedupeLedger.EmitRequest> toRelease = new ArrayList<>();
        for (int i = 0; i < results.size(); i++) {
            DedupeLedger.ClaimResult result = results.get(i);
            if (result.status() == DedupeLedger.ClaimStatus.CLAIMED_NEW) {
                DedupeLedger.ClaimRequest req = claimRequests.get(i);
                toRelease.add(new DedupeLedger.EmitRequest(req.invoiceId(), req.sourceId()));
            }
        }
        if (!toRelease.isEmpty()) {
            externalLedger.releaseUnboundClaims(toRelease);
        }
    }

    private void accumulateOrQueue(
            ConsumerRecord<String, InvoiceIssuedEvent> record,
            DedupeLedger.ClaimRequest req,
            DedupeLedger.ClaimResult result,
            List<DedupeLedger.EmitRequest> emitRequests,
            List<AuthoritativeRewardLedger.InvoiceAwardRecord> lifetimeRecords,
            List<RecoveredPreboundItem> recoveredWithDeltaId,
            Map<PreboundKey, DeltaSendGroup> preboundGroups,
            Map<CoalesceKey, UnboundWindowGroup> unboundGroups
    ) {
        emitRequests.add(new DedupeLedger.EmitRequest(req.invoiceId(), req.sourceId()));
        InvoiceIssuedEvent event = record.value();
        long points = event.effectivePointsDelta();
        if (lifetimeDedupeEnabled) {
            AuthoritativeRewardLedger.AwardStatus awardStatus = InvoiceIssuedEvent.CANCELLED_TYPE.equals(event.eventType())
                    ? AuthoritativeRewardLedger.AwardStatus.CANCELLED
                    : AuthoritativeRewardLedger.AwardStatus.AWARDED;
            lifetimeRecords.add(new AuthoritativeRewardLedger.InvoiceAwardRecord(
                    event.invoiceId(),
                    event.companyId(),
                    awardStatus,
                    points,
                    Instant.now(),
                    event.eventId()
            ));
        }

        long windowStart = Math.floorDiv(record.timestamp(), windowMs) * windowMs;
        if (result.hasStoredDeltaId()) {
            recoveredWithDeltaId.add(new RecoveredPreboundItem(
                    record.partition(),
                    record.offset(),
                    windowStart,
                    req.companyId(),
                    req.invoiceId(),
                    req.sourceId(),
                    result.storedDeltaId(),
                    result.storedDeltaPoints(),
                    points
            ));
            return;
        }

        CoalesceKey key = new CoalesceKey(record.partition(), windowStart, req.companyId());
        UnboundWindowGroup group = unboundGroups.get(key);
        if (group == null) {
            group = new UnboundWindowGroup(record.offset());
            unboundGroups.put(key, group);
        }
        group.add(record.offset(), req.invoiceId(), req.sourceId(), points, "");
    }

    private static void addPrebound(
            Map<PreboundKey, DeltaSendGroup> preboundGroups,
            int partition,
            String deltaId,
            long windowStart,
            String companyId,
            long authoritativePoints,
            long fallbackPoints
    ) {
        PreboundKey key = new PreboundKey(partition, deltaId);
        DeltaSendGroup group = preboundGroups.get(key);
        if (group == null) {
            preboundGroups.put(key, new DeltaSendGroup(windowStart, companyId, authoritativePoints, fallbackPoints));
        } else {
            group.merge(authoritativePoints, fallbackPoints);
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

    private record RecoveredPreboundItem(
            int partition,
            long offset,
            long windowStart,
            String companyId,
            String dedupeKey,
            String sourceId,
            String storedDeltaId,
            long storedDeltaPoints,
            long itemPoints
    ) {
    }

    private record PreboundKey(int partition, String storedDeltaId) {
    }

    private record CoalesceKey(int partition, long windowStart, String companyId) {
    }

    private record BoundItem(String invoiceId, String sourceId, long points, String expectedOldDeltaId) {
    }

    private static final class UnboundWindowGroup {
        long minOffset;
        long maxOffset;
        final List<BoundItem> items = new ArrayList<>();

        UnboundWindowGroup(long initialOffset) {
            this.minOffset = initialOffset;
            this.maxOffset = initialOffset;
        }

        void add(long offset, String invoiceId, String sourceId, long points, String expectedOldDeltaId) {
            if (offset < minOffset) {
                minOffset = offset;
            }
            if (offset > maxOffset) {
                maxOffset = offset;
            }
            items.add(new BoundItem(invoiceId, sourceId, points, expectedOldDeltaId));
        }

        long totalPoints() {
            long sum = 0L;
            for (BoundItem item : items) {
                sum += item.points();
            }
            return sum;
        }
    }

    private static final class DeltaSendGroup {
        final long windowStart;
        final String companyId;
        long authoritativePoints;
        long summedFallbackPoints;

        DeltaSendGroup(long windowStart, String companyId, long authoritativePoints, long fallbackPoints) {
            this.windowStart = windowStart;
            this.companyId = companyId;
            this.authoritativePoints = authoritativePoints != 0L ? authoritativePoints : 0L;
            this.summedFallbackPoints = fallbackPoints;
        }

        void merge(long candidateAuthoritativePoints, long fallbackPoints) {
            if (candidateAuthoritativePoints != 0L && this.authoritativePoints == 0L) {
                this.authoritativePoints = candidateAuthoritativePoints;
            }
            this.summedFallbackPoints += fallbackPoints;
        }

        long effectivePoints() {
            return authoritativePoints != 0L ? authoritativePoints : summedFallbackPoints;
        }
    }
}
