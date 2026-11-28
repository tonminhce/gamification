package com.vnpt.einvoice.gamification.ledger;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Redis-backed atomic CAS {@link DedupeLedger} implementing the {@code CLAIMED -> EMITTED}
 * state machine via pipelined Lua {@code EVALSHA} so invoice deduplication scales to high
 * throughput in 1 network round-trip per batch across {@code {invoiceId}} cluster slots.
 */
@Service
@ConditionalOnProperty(name = "app.dedupe.mode", havingValue = "external-ledger")
public class RedisLwtDedupeLedger implements DedupeLedger {

    private static final String KEY_PREFIX = "einv:dedupe-ledger:{";
    private static final String KEY_SUFFIX = "}";
    private static final int PIPELINE_CHUNK_SIZE = 1_000;
    private static final StringRedisSerializer SERIALIZER = StringRedisSerializer.UTF_8;
    private static final byte[] CLAIM_ACTION_BYTES = "CLAIM".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] EMIT_ACTION_BYTES = "EMIT".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] ZERO_BYTES = new byte[]{'0'};

    private final StringRedisTemplate redisTemplate;
    private final byte[] scriptBytes;
    private final long claimLeaseMs;
    private final byte[] claimLeaseBytes;
    private volatile String scriptSha;

    public RedisLwtDedupeLedger(StringRedisTemplate redisTemplate, long claimLeaseMs) {
        this.redisTemplate = redisTemplate;
        this.claimLeaseMs = Math.max(100L, claimLeaseMs);
        this.claimLeaseBytes = Long.toString(this.claimLeaseMs).getBytes(StandardCharsets.US_ASCII);
        DefaultRedisScript<List<?>> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("scripts/claim_invoice_lwt.lua"));
        this.scriptBytes = script.getScriptAsString().getBytes(StandardCharsets.UTF_8);
    }

    @Autowired
    public RedisLwtDedupeLedger(
            StringRedisTemplate redisTemplate,
            @Value("${app.dedupe.claim-lease-ms:5000}") long claimLeaseMs,
            @SuppressWarnings("unused") @Value("${app.dedupe.mode:streams-rocksdb}") String mode
    ) {
        this(redisTemplate, claimLeaseMs);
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
            for (Object entry : rawResults) {
                if (entry instanceof Throwable error) {
                    throw new IllegalStateException("Dedupe ledger EMIT pipeline entry failed", error);
                }
            }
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
        return switch (code) {
            case 1 -> new ClaimResult(ClaimStatus.CLAIMED_NEW, existingCompany);
            case 2 -> new ClaimResult(ClaimStatus.DUPLICATE_EMITTED, existingCompany);
            case 3 -> new ClaimResult(ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, existingCompany);
            case 4 -> new ClaimResult(ClaimStatus.CONFLICT, existingCompany);
            case 6 -> new ClaimResult(ClaimStatus.IN_FLIGHT_CLAIMED_BY_OTHER, existingCompany);
            default -> throw new IllegalStateException("Unexpected ledger CLAIM code=" + code);
        };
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
}
