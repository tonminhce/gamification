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
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Append-only durable write-ahead outbox & delivery lifecycle tracker for trusted invoice events.
 *
 * <p>When {@code app.outbox.enabled=true}, ingress events are flushed durably to the local outbox
 * journal (with optional periodic relay to Kafka) before returning {@code 202 DURABLE}, ensuring
 * zero silent event loss on JVM crash between API acknowledgment and broker durability. In
 * production multi-node deployments, pair with the PostgreSQL transactional outbox schema in
 * {@code deploy/postgres/reward_ledger_schema.sql} and Debezium CDC.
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
    private final Map<String, OutboxEntry> entriesByInvoice = new ConcurrentHashMap<>();
    private final Object journalLock = new Object();
    private final ScheduledExecutorService relayExecutor;

    public static OutboxService disabled() {
        return new OutboxService(false, "./data/outbox/outbox.wal", null, "invoice-events", RewardMetrics.noop(), 500L);
    }

    @Autowired
    public OutboxService(
            @Value("${app.outbox.enabled:false}") boolean enabled,
            @Value("${app.outbox.journal-path:./data/outbox/outbox.wal}") String journalPath,
            @Autowired(required = false) KafkaTemplate<String, InvoiceIssuedEvent> kafkaTemplate,
            @Value("${app.kafka.topic:invoice-events}") String topic,
            RewardMetrics metrics,
            @Value("${app.outbox.relay-interval-ms:500}") long relayIntervalMs
    ) {
        this.enabled = enabled;
        this.journalPath = Path.of(journalPath);
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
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
        persistRecord(entry);
        entriesByInvoice.put(event.dedupeKey(), entry);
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
            entriesByInvoice.put(entry.event().dedupeKey(), entry);
        }
        metrics.recordOutboxEnqueued(entries.size());
    }

    public void markStatus(InvoiceIssuedEvent event, InvoiceDeliveryStatus status, String detail) {
        if (!enabled || event == null) {
            return;
        }
        OutboxEntry updated = new OutboxEntry(event.eventId(), event, status, Instant.now(), detail);
        persistRecord(updated);
        entriesByInvoice.put(event.dedupeKey(), updated);
    }

    public Optional<OutboxEntry> findLatestByInvoice(String invoiceId) {
        if (invoiceId == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(entriesByInvoice.get(invoiceId));
    }

    public void relayPending() {
        if (!enabled || kafkaTemplate == null) {
            return;
        }
        for (OutboxEntry entry : entriesByInvoice.values()) {
            if (entry.status() != InvoiceDeliveryStatus.PUBLISHING) {
                continue;
            }
            try {
                kafkaTemplate.send(topic, entry.event().invoiceId(), entry.event())
                        .get(5, TimeUnit.SECONDS);
                markStatus(entry.event(), InvoiceDeliveryStatus.DURABLE, "Relayed to Kafka broker acks=all");
                metrics.recordOutboxRelayed(1);
            } catch (Exception ex) {
                metrics.recordOutboxFailed(1);
                log.warn("Outbox relay failed for invoiceId={} eventId={}: {}",
                        entry.event().invoiceId(), entry.outboxId(), ex.getMessage());
            }
        }
    }

    private void persistRecord(OutboxEntry entry) {
        persistBatch(List.of(entry));
    }

    private void persistBatch(List<OutboxEntry> entries) {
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
            } catch (IOException ex) {
                throw new IllegalStateException("Failed to flush outbox WAL journal", ex);
            }
        }
    }

    private void replayJournal() {
        if (!Files.exists(journalPath)) {
            return;
        }
        try {
            List<String> lines = Files.readAllLines(journalPath, StandardCharsets.UTF_8);
            for (String line : lines) {
                if (line.isBlank()) {
                    continue;
                }
                OutboxEntry entry = mapper.readValue(line, OutboxEntry.class);
                if (entry != null && entry.event() != null) {
                    entriesByInvoice.put(entry.event().dedupeKey(), entry);
                }
            }
            log.info("Loaded {} outbox journal entries from {}", entriesByInvoice.size(), journalPath);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to replay outbox WAL journal " + journalPath, ex);
        }
    }

    @PreDestroy
    void shutdown() {
        if (relayExecutor != null) {
            relayExecutor.shutdownNow();
        }
    }
}
