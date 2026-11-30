package com.vnpt.einvoice.gamification.ledger;

import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.connection.SetCondition;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.types.Expiration;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Redis-backed atomic CAS {@link DedupeLedger} implementing the
 * {@code CLAIMED -> BIND_DELTA -> MANIFEST -> EMITTED} state machine via pipelined Lua {@code EVALSHA}
 * so invoice deduplication scales to high throughput across {@code {invoiceId}} cluster slots.
 */
@Service
@ConditionalOnProperty(name = "app.dedupe.mode", havingValue = "external-ledger")
public class RedisLwtDedupeLedger implements DedupeLedger {

    private static final Logger log = LoggerFactory.getLogger(RedisLwtDedupeLedger.class);
    private static final String KEY_PREFIX = "einv:dedupe-ledger:{";
    private static final String MANIFEST_PREFIX = "einv:dedupe-manifest:{";
    private static final String KEY_SUFFIX = "}";
    private static final int PIPELINE_CHUNK_SIZE = 1_000;
    private static final StringRedisSerializer SERIALIZER = StringRedisSerializer.UTF_8;
    private static final byte[] CLAIM_ACTION_BYTES = "CLAIM".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] BIND_DELTA_ACTION_BYTES = "BIND_DELTA".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] REBIND_ACTION_BYTES = "REBIND_UNMANIFESTED".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RELEASE_ACTION_BYTES = "RELEASE".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] EMIT_ACTION_BYTES = "EMIT".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] ZERO_BYTES = new byte[]{'0'};

    private final StringRedisTemplate redisTemplate;
    private final byte[] scriptBytes;
    private final long claimLeaseMs;
    private final byte[] claimLeaseBytes;
    private final RewardMetrics metrics;
    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private volatile String scriptSha;

    public RedisLwtDedupeLedger(StringRedisTemplate redisTemplate, long claimLeaseMs) {
        this(redisTemplate, claimLeaseMs, RewardMetrics.noop());
    }

    public RedisLwtDedupeLedger(StringRedisTemplate redisTemplate, long claimLeaseMs, RewardMetrics metrics) {
        this.redisTemplate = redisTemplate;
        this.claimLeaseMs = Math.max(100L, claimLeaseMs);
        this.claimLeaseBytes = Long.toString(this.claimLeaseMs).getBytes(StandardCharsets.US_ASCII);
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
        DefaultRedisScript<List<?>> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("scripts/claim_invoice_lwt.lua"));
        this.scriptBytes = script.getScriptAsString().getBytes(StandardCharsets.UTF_8);
    }

    public RedisLwtDedupeLedger(
            StringRedisTemplate redisTemplate,
            long claimLeaseMs,
            @SuppressWarnings("unused") String mode
    ) {
        this(redisTemplate, claimLeaseMs, RewardMetrics.noop());
    }

    @Autowired
    public RedisLwtDedupeLedger(
            StringRedisTemplate redisTemplate,
            @Value("${app.dedupe.claim-lease-ms:5000}") long claimLeaseMs,
            RewardMetrics metrics,
            @SuppressWarnings("unused") @Value("${app.dedupe.mode:streams-rocksdb}") String mode
    ) {
        this(redisTemplate, claimLeaseMs, metrics);
    }

    @Override
    public ClaimResult claim(String invoiceId, String companyId, String sourceId, Instant occurredAt, Duration ttl) {
        return claimBatch(
                List.of(new ClaimRequest(invoiceId, companyId, sourceId, occurredAt)),
                ttl
        ).getFirst();
    }

    @Override
    public void markEmitted(String invoiceId, String sourceId, Instant emittedAt) {
        markEmittedBatch(List.of(new EmitRequest(invoiceId, sourceId)), emittedAt);
    }

    @Override
    public List<ClaimResult> claimBatch(List<ClaimRequest> requests, Duration ttl) {
        if (requests.isEmpty()) {
            return List.of();
        }
        long nowMs = System.currentTimeMillis();
        long ttlMs = Math.max(1_000L, ttl != null ? ttl.toMillis() : 86_400_000L);
        byte[] nowBytes = Long.toString(nowMs).getBytes(StandardCharsets.US_ASCII);
        byte[] ttlBytes = Long.toString(ttlMs).getBytes(StandardCharsets.US_ASCII);

        List<ClaimResult> allResults = new ArrayList<>(requests.size());
        for (int start = 0; start < requests.size(); start += PIPELINE_CHUNK_SIZE) {
            List<ClaimRequest> chunk = requests.subList(start, Math.min(requests.size(), start + PIPELINE_CHUNK_SIZE));
            List<Object> rawResults = executePipelineWithNoscriptRetry(connection -> {
                String sha = scriptSha();
                for (ClaimRequest req : chunk) {
                    connection.scriptingCommands().evalSha(
                            sha,
                            ReturnType.MULTI,
                            1,
                            SERIALIZER.serialize(ledgerKey(req.invoiceId())),
                            CLAIM_ACTION_BYTES,
                            SERIALIZER.serialize(req.companyId()),
                            SERIALIZER.serialize(req.sourceId()),
                            nowBytes,
                            ttlBytes,
                            claimLeaseBytes
                    );
                }
            });
            if (rawResults.size() != chunk.size()) {
                throw new IllegalStateException("Dedupe ledger CLAIM pipeline returned "
                        + rawResults.size() + " results for " + chunk.size() + " requests");
            }
            for (int i = 0; i < chunk.size(); i++) {
                allResults.add(parseClaimResult(rawResults.get(i), chunk.get(i).invoiceId()));
            }
        }
        return allResults;
    }

    @Override
    public Map<String, String> bindDeltaBatch(List<BindDeltaRequest> requests) {
        Map<String, BoundDelta> boundWithPoints = bindDeltaBatchWithPoints(requests);
        if (boundWithPoints.isEmpty()) {
            return Map.of();
        }
        Map<String, String> result = new LinkedHashMap<>(boundWithPoints.size());
        for (Map.Entry<String, BoundDelta> entry : boundWithPoints.entrySet()) {
            result.put(entry.getKey(), entry.getValue().deltaId());
        }
        return result;
    }

    @Override
    public Map<String, BoundDelta> bindDeltaBatchWithPoints(List<BindDeltaRequest> requests) {
        if (requests.isEmpty()) {
            return Map.of();
        }
        long nowMs = System.currentTimeMillis();
        byte[] nowBytes = Long.toString(nowMs).getBytes(StandardCharsets.US_ASCII);
        Map<String, BoundDelta> bound = new LinkedHashMap<>(requests.size());

        for (int start = 0; start < requests.size(); start += PIPELINE_CHUNK_SIZE) {
            List<BindDeltaRequest> chunk = requests.subList(start, Math.min(requests.size(), start + PIPELINE_CHUNK_SIZE));
            List<Object> rawResults = executePipelineWithNoscriptRetry(connection -> {
                String sha = scriptSha();
                for (BindDeltaRequest req : chunk) {
                    byte[] pointsBytes = req.deltaPoints() != 0L
                            ? Long.toString(req.deltaPoints()).getBytes(StandardCharsets.US_ASCII)
                            : ZERO_BYTES;
                    connection.scriptingCommands().evalSha(
                            sha,
                            ReturnType.MULTI,
                            1,
                            SERIALIZER.serialize(ledgerKey(req.invoiceId())),
                            BIND_DELTA_ACTION_BYTES,
                            nowBytes,
                            claimLeaseBytes,
                            SERIALIZER.serialize(req.sourceId()),
                            SERIALIZER.serialize(req.deltaId()),
                            pointsBytes
                    );
                }
            });
            if (rawResults.size() != chunk.size()) {
                throw new IllegalStateException("Dedupe ledger BIND_DELTA pipeline returned "
                        + rawResults.size() + " results for " + chunk.size() + " requests");
            }
            for (int i = 0; i < chunk.size(); i++) {
                BindDeltaRequest req = chunk.get(i);
                BoundDelta resolved = parseBindDeltaResult(rawResults.get(i), req.invoiceId());
                bound.put(req.invoiceId(), resolved);
            }
        }
        return bound;
    }

    @Override
    public Map<String, BoundDelta> rebindUnmanifestedBatch(List<RebindDeltaRequest> requests) {
        if (requests.isEmpty()) {
            return Map.of();
        }
        long nowMs = System.currentTimeMillis();
        byte[] nowBytes = Long.toString(nowMs).getBytes(StandardCharsets.US_ASCII);
        Map<String, BoundDelta> rebound = new LinkedHashMap<>(requests.size());

        for (int start = 0; start < requests.size(); start += PIPELINE_CHUNK_SIZE) {
            List<RebindDeltaRequest> chunk = requests.subList(start, Math.min(requests.size(), start + PIPELINE_CHUNK_SIZE));
            List<Object> rawResults = executePipelineWithNoscriptRetry(connection -> {
                String sha = scriptSha();
                for (RebindDeltaRequest req : chunk) {
                    connection.scriptingCommands().evalSha(
                            sha,
                            ReturnType.MULTI,
                            1,
                            SERIALIZER.serialize(ledgerKey(req.invoiceId())),
                            REBIND_ACTION_BYTES,
                            nowBytes,
                            SERIALIZER.serialize(req.expectedOldDeltaId() != null ? req.expectedOldDeltaId() : ""),
                            SERIALIZER.serialize(req.sourceId()),
                            SERIALIZER.serialize(req.newDeltaId())
                    );
                }
            });
            if (rawResults.size() != chunk.size()) {
                throw new IllegalStateException("Dedupe ledger REBIND_UNMANIFESTED pipeline returned "
                        + rawResults.size() + " results for " + chunk.size() + " requests");
            }
            for (int i = 0; i < chunk.size(); i++) {
                RebindDeltaRequest req = chunk.get(i);
                rebound.put(req.invoiceId(), parseBindDeltaResult(rawResults.get(i), req.invoiceId()));
            }
        }
        return rebound;
    }

    @Override
    public Map<String, DeltaManifest> getManifests(Collection<String> deltaIds) {
        if (deltaIds == null || deltaIds.isEmpty()) {
            return Map.of();
        }
        List<String> idList = deltaIds instanceof List<String> list ? list : new ArrayList<>(deltaIds);
        Map<String, DeltaManifest> manifests = new LinkedHashMap<>(idList.size());
        for (int start = 0; start < idList.size(); start += PIPELINE_CHUNK_SIZE) {
            List<String> chunk = idList.subList(start, Math.min(idList.size(), start + PIPELINE_CHUNK_SIZE));
            List<Object> rawResults = runPipeline(connection -> {
                for (String deltaId : chunk) {
                    connection.stringCommands().get(SERIALIZER.serialize(manifestKey(deltaId)));
                }
            });
            for (int i = 0; i < chunk.size() && i < rawResults.size(); i++) {
                Object val = rawResults.get(i);
                if (val == null) {
                    continue;
                }
                String json = decodeStringElement(val);
                if (!json.isBlank()) {
                    manifests.put(chunk.get(i), jsonMapper.readValue(json, DeltaManifest.class));
                }
            }
        }
        return manifests;
    }

    @Override
    public void putManifests(Collection<DeltaManifest> manifests, Duration ttl) {
        if (manifests == null || manifests.isEmpty()) {
            return;
        }
        long ttlMs = Math.max(1_000L, ttl != null ? ttl.toMillis() : 90_000_000L);
        Expiration expiration = Expiration.milliseconds(ttlMs);
        List<DeltaManifest> list = manifests instanceof List<DeltaManifest> l ? l : new ArrayList<>(manifests);
        for (int start = 0; start < list.size(); start += PIPELINE_CHUNK_SIZE) {
            List<DeltaManifest> chunk = list.subList(start, Math.min(list.size(), start + PIPELINE_CHUNK_SIZE));
            List<Object> results = runPipeline(connection -> {
                for (DeltaManifest manifest : chunk) {
                    byte[] keyBytes = SERIALIZER.serialize(manifestKey(manifest.deltaId()));
                    byte[] valueBytes = jsonMapper.writeValueAsBytes(manifest);
                    connection.stringCommands().set(keyBytes, valueBytes, SetCondition.ifAbsent(), expiration);
                }
            });
            for (Object item : results) {
                if (item instanceof Throwable error) {
                    throw new IllegalStateException("Dedupe manifest write pipeline failed", error);
                }
            }
        }
    }

    @Override
    public void releaseUnboundClaims(List<EmitRequest> requests) {
        if (requests == null || requests.isEmpty()) {
            return;
        }
        for (int start = 0; start < requests.size(); start += PIPELINE_CHUNK_SIZE) {
            List<EmitRequest> chunk = requests.subList(start, Math.min(requests.size(), start + PIPELINE_CHUNK_SIZE));
            try {
                executePipelineWithNoscriptRetry(connection -> {
                    String sha = scriptSha();
                    for (EmitRequest req : chunk) {
                        connection.scriptingCommands().evalSha(
                                sha,
                                ReturnType.MULTI,
                                1,
                                SERIALIZER.serialize(ledgerKey(req.invoiceId())),
                                RELEASE_ACTION_BYTES,
                                SERIALIZER.serialize(req.sourceId())
                        );
                    }
                });
            } catch (Exception ex) {
                log.debug("Best-effort unbound claim release failed: {}", ex.getMessage());
            }
        }
    }

    @Override
    public void markEmittedBatch(List<EmitRequest> requests, Instant emittedAt) {
        if (requests.isEmpty()) {
            return;
        }
        long nowMs = emittedAt != null ? emittedAt.toEpochMilli() : System.currentTimeMillis();
        byte[] nowBytes = Long.toString(nowMs).getBytes(StandardCharsets.US_ASCII);

        for (int start = 0; start < requests.size(); start += PIPELINE_CHUNK_SIZE) {
            List<EmitRequest> chunk = requests.subList(start, Math.min(requests.size(), start + PIPELINE_CHUNK_SIZE));
            List<Object> rawResults = executePipelineWithNoscriptRetry(connection -> {
                String sha = scriptSha();
                for (EmitRequest req : chunk) {
                    connection.scriptingCommands().evalSha(
                            sha,
                            ReturnType.MULTI,
                            1,
                            SERIALIZER.serialize(ledgerKey(req.invoiceId())),
                            EMIT_ACTION_BYTES,
                            EMPTY_BYTES,
                            SERIALIZER.serialize(req.sourceId()),
                            nowBytes,
                            ZERO_BYTES,
                            claimLeaseBytes
                    );
                }
            });
            if (rawResults.size() != chunk.size()) {
                throw new IllegalStateException("Dedupe ledger EMIT pipeline returned "
                        + rawResults.size() + " results for " + chunk.size() + " requests");
            }
            for (int i = 0; i < chunk.size(); i++) {
                Object entry = rawResults.get(i);
                if (entry instanceof Throwable error) {
                    throw new IllegalStateException("Dedupe ledger EMIT pipeline entry failed", error);
                }
                inspectEmitResult(entry, chunk.get(i));
            }
        }
    }

    private void inspectEmitResult(Object rawEntry, EmitRequest req) {
        if (!(rawEntry instanceof List<?> tuple) || tuple.isEmpty()) {
            throw new IllegalStateException("Dedupe ledger EMIT returned empty/invalid result for invoiceId="
                    + req.invoiceId());
        }
        int code = parseIntElement(tuple.getFirst());
        String existingCompany = tuple.size() > 1 ? decodeStringElement(tuple.get(1)) : "";
        switch (code) {
            case 5 -> {
                // MARKED_EMITTED normally
            }
            case 2 -> log.debug("Dedupe ledger EMIT saw already EMITTED state: invoiceId={} sourceId={} company={}",
                    req.invoiceId(), req.sourceId(), existingCompany);
            case 6 -> {
                metrics.recordDedupeLedgerEmitLeaseLost();
                log.warn("Dedupe ledger EMIT lost lease before markEmitted: invoiceId={} sourceId={} company={}",
                        req.invoiceId(), req.sourceId(), existingCompany);
            }
            case 0 -> {
                metrics.recordDedupeLedgerEmitLeaseLost();
                log.warn("Dedupe ledger key vanished before EMIT: invoiceId={} sourceId={}",
                        req.invoiceId(), req.sourceId());
                throw new IllegalStateException("Dedupe ledger key vanished before EMIT for invoiceId="
                        + req.invoiceId());
            }
            default -> throw new IllegalStateException("Unexpected ledger EMIT code=" + code
                    + " for invoiceId=" + req.invoiceId());
        }
    }

    private List<Object> executePipelineWithNoscriptRetry(
            java.util.function.Consumer<org.springframework.data.redis.connection.RedisConnection> pipelineWriter
    ) {
        scriptSha();
        try {
            List<Object> results = runPipeline(pipelineWriter);
            if (!containsNoscriptError(results)) {
                return results;
            }
        } catch (DataAccessException ex) {
            if (!isNoscript(ex)) {
                throw ex;
            }
        }
        scriptSha = null;
        scriptSha();
        List<Object> retried = runPipeline(pipelineWriter);
        for (Object item : retried) {
            if (item instanceof Throwable error) {
                throw new IllegalStateException("Dedupe ledger pipeline failed after NOSCRIPT reload", error);
            }
        }
        return retried;
    }

    private List<Object> runPipeline(
            java.util.function.Consumer<org.springframework.data.redis.connection.RedisConnection> pipelineWriter
    ) {
        List<Object> results = redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
            pipelineWriter.accept(connection);
            return null;
        });
        return results != null ? results : List.of();
    }

    private String scriptSha() {
        String sha = scriptSha;
        if (sha == null) {
            synchronized (this) {
                sha = scriptSha;
                if (sha == null) {
                    sha = redisTemplate.execute((RedisCallback<String>) connection ->
                            connection.scriptingCommands().scriptLoad(scriptBytes)
                    );
                    if (sha == null) {
                        throw new IllegalStateException("Redis returned no script SHA for claim_invoice_lwt.lua");
                    }
                    scriptSha = sha;
                }
            }
        }
        return sha;
    }

    private static boolean containsNoscriptError(List<Object> results) {
        for (Object item : results) {
            if (item instanceof Throwable error) {
                if (isNoscript(error)) {
                    return true;
                }
                throw new IllegalStateException("Dedupe ledger pipeline command failed", error);
            }
        }
        return false;
    }

    private static boolean isNoscript(Throwable throwable) {
        Throwable cur = throwable;
        while (cur != null) {
            String msg = cur.getMessage();
            if (msg != null && msg.contains("NOSCRIPT")) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private static ClaimResult parseClaimResult(Object rawEntry, String invoiceId) {
        if (!(rawEntry instanceof List<?> tuple) || tuple.isEmpty()) {
            throw new IllegalStateException("Dedupe ledger CLAIM returned empty/invalid result for invoiceId=" + invoiceId);
        }
        int code = parseIntElement(tuple.getFirst());
        String existingCompany = tuple.size() > 1 ? decodeStringElement(tuple.get(1)) : "";
        String storedDeltaId = tuple.size() > 2 ? decodeStringElement(tuple.get(2)) : "";
        long storedDeltaPoints = tuple.size() > 3 ? parseLongElement(tuple.get(3), 0L) : 0L;
        return switch (code) {
            case 1 -> new ClaimResult(ClaimStatus.CLAIMED_NEW, existingCompany, storedDeltaId, storedDeltaPoints);
            case 2 -> new ClaimResult(ClaimStatus.DUPLICATE_EMITTED, existingCompany, storedDeltaId, storedDeltaPoints);
            case 3 -> new ClaimResult(ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, existingCompany, storedDeltaId, storedDeltaPoints);
            case 4 -> new ClaimResult(ClaimStatus.CONFLICT, existingCompany, storedDeltaId, storedDeltaPoints);
            case 6 -> new ClaimResult(ClaimStatus.IN_FLIGHT_CLAIMED_BY_OTHER, existingCompany, storedDeltaId, storedDeltaPoints);
            default -> throw new IllegalStateException("Unexpected ledger CLAIM code=" + code);
        };
    }

    private static BoundDelta parseBindDeltaResult(Object rawEntry, String invoiceId) {
        if (!(rawEntry instanceof List<?> tuple) || tuple.isEmpty()) {
            throw new IllegalStateException("Dedupe ledger BIND_DELTA returned empty/invalid result for invoiceId="
                    + invoiceId);
        }
        int code = parseIntElement(tuple.getFirst());
        String payload = tuple.size() > 1 ? decodeStringElement(tuple.get(1)) : "";
        long boundPoints = tuple.size() > 2 ? parseLongElement(tuple.get(2), 0L) : 0L;
        return switch (code) {
            case 1, 2 -> {
                if (payload.isBlank()) {
                    throw new IllegalStateException("Dedupe ledger BIND_DELTA returned blank deltaId for invoiceId="
                            + invoiceId);
                }
                yield new BoundDelta(payload, boundPoints);
            }
            case 0 -> throw new IllegalStateException("Dedupe ledger key missing during BIND_DELTA for invoiceId="
                    + invoiceId);
            case 3 -> throw new IllegalStateException("Invoice " + invoiceId
                    + " transitioned to EMITTED concurrently before delta send; retrying batch cleanly");
            case 6 -> throw new IllegalStateException("Invoice " + invoiceId
                    + " lease stolen by another active consumer during BIND_DELTA; retrying without committing offset");
            default -> throw new IllegalStateException("Unexpected ledger BIND_DELTA code=" + code);
        };
    }

    private static long parseLongElement(Object value, long defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Number num) {
            return num.longValue();
        }
        String text = decodeStringElement(value);
        if (text.isBlank()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(text.trim());
        } catch (NumberFormatException ignored) {
            return defaultValue;
        }
    }

    private static int parseIntElement(Object value) {
        if (value instanceof Number num) {
            return num.intValue();
        }
        return Integer.parseInt(decodeStringElement(value));
    }

    private static String decodeStringElement(Object value) {
        if (value == null) {
            return "";
        }
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return value.toString();
    }

    private static String ledgerKey(String invoiceId) {
        return KEY_PREFIX + invoiceId + KEY_SUFFIX;
    }

    private static String manifestKey(String deltaId) {
        return MANIFEST_PREFIX + deltaId + KEY_SUFFIX;
    }
}
