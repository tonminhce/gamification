package com.vnpt.einvoice.gamification.invoice;

import com.vnpt.einvoice.gamification.api.InvoiceDeliveryStatus;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import jakarta.annotation.PreDestroy;
import java.io.BufferedReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded-memory, compacted write-ahead outbox & delivery lifecycle tracker for trusted invoice events.
 *
 * <p>Uses streaming WAL replay, periodic WAL compaction retaining only unacknowledged
 * {@code PUBLISHING} entries plus bounded recent statuses, FIFO status cache eviction so heap remains
 * O(maxStatusEntries) at high volume, and concurrent {@code CompletableFuture.allOf} batch relay.
 * For production multi-node RPO=0 across node failure, use Kafka {@code broker-ack} or shared
 * PostgreSQL transactional outbox ({@code deploy/postgres/reward_ledger_schema.sql}) + Debezium CDC.
 */
@Service
@EnableScheduling
@ConditionalOnProperty(name = "app.roles.ingress-enabled", havingValue = "true", matchIfMissing = true)
public class OutboxService {

    private static final Logger log = LoggerFactory.getLogger(OutboxService.class);

    public record OutboxEntry(
            String outboxId,
            InvoiceIssuedEvent event,
            InvoiceDeliveryStatus status,
            Instant updatedAt,
            String detail
    ) {
    }

    private final boolean enabled;
    private final Path journalPath;
    private final KafkaTemplate<String, InvoiceIssuedEvent> kafkaTemplate;
    private final String topic;
    private final RewardMetrics metrics;
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final Map<String, OutboxEntry> pendingByKey = new ConcurrentHashMap<>();
    private final Map<String, OutboxEntry> recentStatuses = new ConcurrentHashMap<>();
    private final Queue<String> recentStatusOrder = new ConcurrentLinkedQueue<>();
    private final int maxStatusEntries;
    private final long compactionThresholdLines;
    private final AtomicLong journalLinesSinceCompaction = new AtomicLong();
    private final Object journalLock = new Object();
    private final ScheduledExecutorService relayExecutor;

    public static OutboxService disabled() {
        return new OutboxService(false, "./data/outbox/outbox.wal", null, "invoice-events",
                RewardMetrics.noop(), 500L, 100_000, 50_000L);
    }

    public OutboxService(
            boolean enabled,
            String journalPath,
            KafkaTemplate<String, InvoiceIssuedEvent> kafkaTemplate,
            String topic,
            RewardMetrics metrics,
            long relayIntervalMs
    ) {
        this(enabled, journalPath, kafkaTemplate, topic, metrics, relayIntervalMs, 100_000, 50_000L);
    }

    @Autowired
    public OutboxService(
            @Value("${app.outbox.enabled:false}") boolean enabled,
            @Value("${app.outbox.journal-path:./data/outbox/outbox.wal}") String journalPath,
            @Autowired(required = false) KafkaTemplate<String, InvoiceIssuedEvent> kafkaTemplate,
            @Value("${app.kafka.topic:invoice-events}") String topic,
            RewardMetrics metrics,
            @Value("${app.outbox.relay-interval-ms:500}") long relayIntervalMs,
            @Value("${app.outbox.max-status-entries:100000}") int maxStatusEntries,
            @Value("${app.outbox.compaction-threshold-lines:50000}") long compactionThresholdLines
    ) {
        this.enabled = enabled;
        this.journalPath = Path.of(journalPath);
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
        this.maxStatusEntries = Math.max(100, maxStatusEntries);
        this.compactionThresholdLines = Math.max(100L, compactionThresholdLines);
        if (this.enabled) {
            replayJournal();
            this.relayExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "outbox-relay");
                t.setDaemon(true);
                return t;
            });
            long interval = Math.max(100L, relayIntervalMs);
            this.relayExecutor.scheduleWithFixedDelay(this::relayPending, interval, interval, TimeUnit.MILLISECONDS);
        } else {
            this.relayExecutor = null;
        }
    }

    public boolean isEnabled() {
        return enabled;
    }

    public int trackedStatusCount() {
        return recentStatuses.size();
    }

    public int pendingCount() {
        return pendingByKey.size();
    }

    public void appendPending(InvoiceIssuedEvent event) {
        if (!enabled || event == null) {
            return;
        }
        OutboxEntry entry = new OutboxEntry(
                event.eventId(),
                event,
                InvoiceDeliveryStatus.PUBLISHING,
                Instant.now(),
                "Persisted in outbox journal awaiting Kafka broker ACK"
        );
        persistBatch(List.of(entry));
        putInMemoryStatus(event.dedupeKey(), entry);
        metrics.recordOutboxEnqueued(1);
    }

    public void appendPendingBatch(List<InvoiceIssuedEvent> events) {
        if (!enabled || events == null || events.isEmpty()) {
            return;
        }
        Instant now = Instant.now();
        List<OutboxEntry> entries = new ArrayList<>(events.size());
        for (InvoiceIssuedEvent event : events) {
            OutboxEntry entry = new OutboxEntry(
                    event.eventId(),
                    event,
                    InvoiceDeliveryStatus.PUBLISHING,
                    now,
                    "Persisted in outbox journal awaiting Kafka broker ACK"
            );
            entries.add(entry);
        }
        persistBatch(entries);
        for (OutboxEntry entry : entries) {
            putInMemoryStatus(entry.event().dedupeKey(), entry);
        }
        metrics.recordOutboxEnqueued(entries.size());
    }

    public void markStatus(InvoiceIssuedEvent event, InvoiceDeliveryStatus status, String detail) {
        if (!enabled || event == null) {
            return;
        }
        OutboxEntry updated = new OutboxEntry(event.eventId(), event, status, Instant.now(), detail);
        persistBatch(List.of(updated));
        putInMemoryStatus(event.dedupeKey(), updated);
    }

    public Optional<OutboxEntry> findLatestByInvoice(String invoiceId) {
        if (invoiceId == null) {
            return Optional.empty();
        }
        OutboxEntry pending = pendingByKey.get(invoiceId);
        if (pending != null) {
            return Optional.of(pending);
        }
        return Optional.ofNullable(recentStatuses.get(invoiceId));
    }

    public void relayPending() {
        if (!enabled || kafkaTemplate == null || pendingByKey.isEmpty()) {
            return;
        }
        List<OutboxEntry> snapshot = new ArrayList<>(pendingByKey.values());
        if (snapshot.isEmpty()) {
            return;
        }
        List<CompletableFuture<?>> futures = new ArrayList<>(snapshot.size());
        List<OutboxEntry> relayed = new ArrayList<>(snapshot.size());
        List<OutboxEntry> completed = new ArrayList<>(snapshot.size());
        Instant now = Instant.now();

        for (OutboxEntry entry : snapshot) {
            if (entry.status() != InvoiceDeliveryStatus.PUBLISHING) {
                continue;
            }
            try {
                CompletableFuture<?> f = kafkaTemplate.send(topic, entry.event().invoiceId(), entry.event())
                        .whenComplete((ok, ex) -> {
                            if (ex != null) {
                                metrics.recordOutboxFailed(1);
                                log.warn("Outbox async relay failed for invoiceId={} eventId={}: {}",
                                        entry.event().invoiceId(), entry.outboxId(), ex.getMessage());
                            } else {
                                synchronized (completed) {
                                    completed.add(new OutboxEntry(
                                            entry.outboxId(),
                                            entry.event(),
                                            InvoiceDeliveryStatus.DURABLE,
                                            now,
                                            "Relayed to Kafka broker acks=all"
                                    ));
                                }
                            }
                        });
                futures.add(f);
                relayed.add(entry);
            } catch (Exception ex) {
                metrics.recordOutboxFailed(1);
                log.warn("Outbox relay send failed for invoiceId={} eventId={}: {}",
                        entry.event().invoiceId(), entry.outboxId(), ex.getMessage());
            }
        }
        if (!futures.isEmpty()) {
            try {
                CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
            } catch (Exception ex) {
                log.debug("Batch outbox relay await finished with exception: {}", ex.getMessage());
            }
        }
        if (!completed.isEmpty()) {
            persistBatch(completed);
            for (OutboxEntry entry : completed) {
                putInMemoryStatus(entry.event().dedupeKey(), entry);
            }
            metrics.recordOutboxRelayed(completed.size());
        }
    }

    public void compactJournal() {
        if (!enabled || !Files.exists(journalPath)) {
            return;
        }
        synchronized (journalLock) {
            try {
                Files.createDirectories(journalPath.getParent());
                Path tmp = journalPath.resolveSibling(journalPath.getFileName() + ".compact.tmp");
                List<OutboxEntry> toRetain = new ArrayList<>(pendingByKey.values());
                for (OutboxEntry entry : recentStatuses.values()) {
                    if (entry.status() != InvoiceDeliveryStatus.PUBLISHING) {
                        toRetain.add(entry);
                    }
                }
                StringBuilder sb = new StringBuilder(Math.max(256, toRetain.size() * 192));
                for (OutboxEntry entry : toRetain) {
                    sb.append(mapper.writeValueAsString(entry)).append('\n');
                }
                byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
                try (FileChannel channel = FileChannel.open(
                        tmp,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.TRUNCATE_EXISTING,
                        StandardOpenOption.WRITE)) {
                    ByteBuffer buf = ByteBuffer.wrap(bytes);
                    while (buf.hasRemaining()) {
                        channel.write(buf);
                    }
                    channel.force(true);
                }
                Files.move(tmp, journalPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                journalLinesSinceCompaction.set(toRetain.size());
            } catch (IOException ex) {
                log.warn("Failed to compact outbox WAL journal {}", journalPath, ex);
            }
        }
    }

    private void putInMemoryStatus(String key, OutboxEntry entry) {
        if (entry.status() == InvoiceDeliveryStatus.PUBLISHING) {
            pendingByKey.put(key, entry);
        } else {
            pendingByKey.remove(key);
        }
        boolean isNew = recentStatuses.put(key, entry) == null;
        if (isNew) {
            recentStatusOrder.add(key);
        }
        while (recentStatuses.size() > maxStatusEntries) {
            String evicted = recentStatusOrder.poll();
            if (evicted == null) {
                break;
            }
            // Never drop unacknowledged PUBLISHING entries from eviction cleanup.
            if (!pendingByKey.containsKey(evicted)) {
                recentStatuses.remove(evicted);
            }
        }
    }

    private void persistBatch(List<OutboxEntry> entries) {
        boolean shouldCompact = false;
        synchronized (journalLock) {
            try {
                Files.createDirectories(journalPath.getParent());
                StringBuilder sb = new StringBuilder(entries.size() * 192);
                for (OutboxEntry entry : entries) {
                    sb.append(mapper.writeValueAsString(entry)).append('\n');
                }
                byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
                try (FileChannel channel = FileChannel.open(
                        journalPath,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.APPEND)) {
                    ByteBuffer buffer = ByteBuffer.wrap(bytes);
                    while (buffer.hasRemaining()) {
                        channel.write(buffer);
                    }
                    channel.force(true);
                }
                long lines = journalLinesSinceCompaction.addAndGet(entries.size());
                shouldCompact = lines >= compactionThresholdLines;
            } catch (IOException ex) {
                throw new IllegalStateException("Failed to flush outbox WAL journal", ex);
            }
        }
        if (shouldCompact) {
            compactJournal();
        }
    }

    private void replayJournal() {
        if (!Files.exists(journalPath)) {
            return;
        }
        long linesRead = 0L;
        try (BufferedReader reader = Files.newBufferedReader(journalPath, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                linesRead++;
                OutboxEntry entry = mapper.readValue(line, OutboxEntry.class);
                if (entry != null && entry.event() != null) {
                    putInMemoryStatus(entry.event().dedupeKey(), entry);
                }
            }
            journalLinesSinceCompaction.set(linesRead);
            log.info("Streamed {} outbox journal lines from {} (pending={}, boundedStatuses={})",
                    linesRead, journalPath, pendingByKey.size(), recentStatuses.size());
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to replay outbox WAL journal " + journalPath, ex);
        }
        if (linesRead >= compactionThresholdLines) {
            compactJournal();
        }
    }

    @PreDestroy
    void shutdown() {
        if (relayExecutor != null) {
            relayExecutor.shutdownNow();
        }
    }
}
