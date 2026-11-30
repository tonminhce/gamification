package com.vnpt.einvoice.gamification.ledger;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.KafkaStreams;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "spring.main.allow-bean-definition-overriding=true"
)
@Import(ExternalLedgerProcessorIntegrationTest.FaultInjectingDeltaKafkaConfig.class)
class ExternalLedgerProcessorIntegrationTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7.4-alpine")
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("app.dedupe.mode", () -> "external-ledger");
        registry.add("app.dedupe.claim-lease-ms", () -> 200);
        registry.add("app.kafka.partitions", () -> 2);
        registry.add("app.streams.threads", () -> 2);
        registry.add("spring.kafka.listener.concurrency", () -> 2);
        registry.add("app.window.size-ms", () -> 200);
        registry.add("app.leaderboard.top-cache-ttl-ms", () -> 0);
    }

    @TestConfiguration
    static class FaultInjectingDeltaKafkaConfig {
        static final AtomicBoolean FAIL_DELTA_SENDS = new AtomicBoolean(false);
        static volatile CountDownLatch FAILURE_OBSERVED = new CountDownLatch(1);

        @SuppressWarnings("unchecked")
        @Bean(name = "deltaKafkaTemplate")
        KafkaTemplate<String, CompanyRewardDelta> deltaKafkaTemplate(ProducerFactory<?, ?> producerFactory) {
            return new KafkaTemplate<>((ProducerFactory<String, CompanyRewardDelta>) producerFactory) {
                @Override
                public CompletableFuture<SendResult<String, CompanyRewardDelta>> send(
                        String topic, String key, CompanyRewardDelta data
                ) {
                    if (FAIL_DELTA_SENDS.get()) {
                        FAILURE_OBSERVED.countDown();
                        return CompletableFuture.failedFuture(new RuntimeException("simulated broker ack failure"));
                    }
                    return super.send(topic, key, data);
                }
            };
        }
    }

    @LocalServerPort
    int port;

    @Autowired
    ApplicationContext context;

    @Autowired
    StringRedisTemplate redisTemplate;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper mapper = JsonMapper.builder().build();

    @Test
    void processesWithoutRocksDbAndLeavesClaimUnemittedOnBrokerFailureUntilRecovered() throws Exception {
        // 1. Verify zero KafkaStreams / RocksDB state beans exist in external-ledger mode
        assertTrue(context.getBeansOfType(KafkaStreams.class).isEmpty());
        assertEquals(1, context.getBeansOfType(ExternalLedgerBatchProcessor.class).size());

        // 2. Healthy batch passes CLAIM -> acks=all -> EMITTED
        assertEquals(202, postJson("/api/invoices/batch", Map.of("invoices", List.of(
                Map.of("invoiceId", "EXT-OK-1", "companyId", "EXT-CO-1"),
                Map.of("invoiceId", "EXT-OK-2", "companyId", "EXT-CO-1"),
                Map.of("invoiceId", "EXT-OK-3", "companyId", "EXT-CO-2")
        ))).statusCode());

        waitForPoints("EXT-CO-1", 20L);
        waitForPoints("EXT-CO-2", 10L);
        assertEquals("EMITTED", redisTemplate.opsForHash().get("einv:dedupe-ledger:{EXT-OK-1}", "state"));

        // 3. Chaos: inject broker ack failure on company-reward-deltas
        FaultInjectingDeltaKafkaConfig.FAILURE_OBSERVED = new CountDownLatch(1);
        FaultInjectingDeltaKafkaConfig.FAIL_DELTA_SENDS.set(true);

        assertEquals(202, postJson("/api/invoices/batch", Map.of("invoices", List.of(
                Map.of("invoiceId", "EXT-CHAOS-1", "companyId", "EXT-CO-CHAOS"),
                Map.of("invoiceId", "EXT-CHAOS-2", "companyId", "EXT-CO-CHAOS")
        ))).statusCode());

        assertTrue(FaultInjectingDeltaKafkaConfig.FAILURE_OBSERVED.await(15, TimeUnit.SECONDS),
                "Expected deltaKafkaTemplate failure to trigger");

        // Must stay CLAIMED (never prematurely EMITTED!) and zero points awarded while failing
        waitForLedgerState("EXT-CHAOS-1", "CLAIMED");
        assertEquals("CLAIMED", redisTemplate.opsForHash().get("einv:dedupe-ledger:{EXT-CHAOS-2}", "state"));
        assertEquals(0L, getJson("/api/companies/EXT-CO-CHAOS/points").path("points").asLong());

        // 4. Restore broker health -> uncommitted batch retries, recovers CLAIMED -> EMITTED, awards exact 20 pts
        FaultInjectingDeltaKafkaConfig.FAIL_DELTA_SENDS.set(false);
        waitForPoints("EXT-CO-CHAOS", 20L);
        waitForLedgerState("EXT-CHAOS-1", "EMITTED");
        assertEquals("EMITTED", redisTemplate.opsForHash().get("einv:dedupe-ledger:{EXT-CHAOS-2}", "state"));
        assertTrue(redisTemplate.opsForHash().get("einv:dedupe-ledger:{EXT-OK-1}", "deltaId") != null);

        // 5. Intra-batch duplicate + conflict -> intra-batch duplicate deduplicated, conflict routed to DLT
        assertEquals(202, postJson("/api/invoices/batch", Map.of("invoices", List.of(
                Map.of("invoiceId", "EXT-INTRA-1", "companyId", "EXT-CO-INTRA"),
                Map.of("invoiceId", "EXT-INTRA-1", "companyId", "EXT-CO-INTRA"),
                Map.of("invoiceId", "EXT-INTRA-1", "companyId", "EXT-INTRA-HIJACK")
        ))).statusCode());
        waitForPoints("EXT-CO-INTRA", 10L);
        assertEquals(0L, getJson("/api/companies/EXT-INTRA-HIJACK/points").path("points").asLong());

        // 6. 2-phase deltaId crash recovery: pre-seed CLAIMED record with bound deltaId already applied by projector,
        //    then re-deliver same invoice -> must recover using storedDeltaId without double-awarding
        long todayEpochDay = Instant.now().getEpochSecond() / 86_400L;
        long todayWindowMs = todayEpochDay * 86_400_000L;
        String preboundDeltaId = "ext:0:" + todayWindowMs + ":EXT-CO-INTRA:999:999";
        redisTemplate.opsForHash().putAll("einv:dedupe-ledger:{EXT-CRASH-BIND}", Map.of(
                "state", "CLAIMED",
                "companyId", "EXT-CO-INTRA",
                "sourceId", "0:999",
                "claimedAtMs", "1",
                "deltaId", preboundDeltaId,
                "deltaPoints", "10"
        ));
        // Simulate projector already applied that delta before crash on today's bucket
        redisTemplate.opsForSet().add(
                "einv:{leaderboard}:processed-deltas:" + todayEpochDay,
                preboundDeltaId
        );
        assertEquals(202, postJson("/api/invoices/simulate", Map.of(
                "invoiceId", "EXT-CRASH-BIND",
                "companyId", "EXT-CO-INTRA"
        )).statusCode());
        waitForLedgerState("EXT-CRASH-BIND", "EMITTED");
        assertEquals(preboundDeltaId, redisTemplate.opsForHash().get("einv:dedupe-ledger:{EXT-CRASH-BIND}", "deltaId"));

        // Send a subsequent fresh invoice for EXT-CO-INTRA and wait for projector convergence -> total must be 20L (10 + 0 + 10)
        assertEquals(202, postJson("/api/invoices/simulate", Map.of(
                "invoiceId", "EXT-CRASH-AFTER",
                "companyId", "EXT-CO-INTRA"
        )).statusCode());
        waitForPoints("EXT-CO-INTRA", 20L);

        // 6b. Finding 02 Chaos Drill: Kafka ACK succeeded for batch {A, B} (+20 pts via manifest), crash happened
        //     mid-EMIT leaving A=EMITTED and B=CLAIMED with storedDeltaPoints=0 -> split-poll recovery of B
        //     MUST reuse manifest deltaId and NOT double-count (+20 total, NEVER +30)!
        String sharedManifestDeltaId = "ext:0:" + todayWindowMs + ":EXT-CO-SPLIT-LIVE:500:501";
        redisTemplate.opsForValue().set(
                "einv:dedupe-manifest:{" + sharedManifestDeltaId + "}",
                "{\"deltaId\":\"" + sharedManifestDeltaId + "\",\"companyId\":\"EXT-CO-SPLIT-LIVE\",\"deltaPoints\":20,\"windowStartMs\":" + todayWindowMs + ",\"invoiceCount\":2}"
        );
        redisTemplate.opsForSet().add(
                "einv:{leaderboard}:processed-deltas:" + todayEpochDay,
                sharedManifestDeltaId
        );
        redisTemplate.opsForZSet().incrementScore("einv:{leaderboard}:board", "EXT-CO-SPLIT-LIVE", 20.0);
        redisTemplate.opsForHash().putAll("einv:dedupe-ledger:{EXT-SPLIT-A}", Map.of(
                "state", "EMITTED",
                "companyId", "EXT-CO-SPLIT-LIVE",
                "sourceId", "old:0:500",
                "claimedAtMs", "1",
                "deltaId", sharedManifestDeltaId
        ));
        redisTemplate.opsForHash().putAll("einv:dedupe-ledger:{EXT-SPLIT-B}", Map.of(
                "state", "CLAIMED",
                "companyId", "EXT-CO-SPLIT-LIVE",
                "sourceId", "old:0:501",
                "claimedAtMs", "1",
                "deltaId", sharedManifestDeltaId
        ));
        assertEquals(202, postJson("/api/invoices/simulate", Map.of(
                "invoiceId", "EXT-SPLIT-B",
                "companyId", "EXT-CO-SPLIT-LIVE"
        )).statusCode());
        waitForLedgerState("EXT-SPLIT-B", "EMITTED");
        assertEquals(20L, getJson("/api/companies/EXT-CO-SPLIT-LIVE/points").path("points").asLong());

        // 7. Replay duplicate + conflict -> duplicate ignored, conflict routed to invoice-events.DLT
        assertEquals(202, postJson("/api/invoices/simulate", Map.of("invoiceId", "EXT-CHAOS-1", "companyId", "EXT-CO-CHAOS")).statusCode());
        assertEquals(202, postJson("/api/invoices/simulate", Map.of("invoiceId", "EXT-CHAOS-1", "companyId", "EXT-HIJACK")).statusCode());

        List<ConsumerRecord<String, String>> dlt = drainDltRecords(2);
        assertTrue(dlt.stream().anyMatch(rec -> {
            var h = rec.headers().lastHeader("x-dlt-reason");
            return h != null
                    && "INVOICE_COMPANY_CONFLICT".equals(new String(h.value(), StandardCharsets.UTF_8))
                    && "EXT-CHAOS-1".equals(rec.key());
        }));
        assertEquals(20L, getJson("/api/companies/EXT-CO-CHAOS/points").path("points").asLong());
        assertEquals(0L, getJson("/api/companies/EXT-HIJACK/points").path("points").asLong());
    }

    private void waitForLedgerState(String invoiceId, String expectedState) throws InterruptedException {
        String key = "einv:dedupe-ledger:{" + invoiceId + "}";
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        Object observed = null;
        while (System.nanoTime() < deadline) {
            observed = redisTemplate.opsForHash().get(key, "state");
            if (expectedState.equals(observed)) {
                return;
            }
            Thread.sleep(25);
        }
        assertEquals(expectedState, observed, "Timed out waiting for ledger state on " + invoiceId);
    }

    private void waitForPoints(String companyId, long expectedPoints) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        long observed = -1;
        while (System.nanoTime() < deadline) {
            observed = getJson("/api/companies/" + companyId + "/points").path("points").asLong();
            if (observed == expectedPoints) {
                return;
            }
            Thread.sleep(50);
        }
        assertEquals(expectedPoints, observed, "Timed out waiting for points on " + companyId);
    }

    private List<ConsumerRecord<String, String>> drainDltRecords(int minExpected) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ext-ledger-dlt-check-" + System.nanoTime());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("invoice-events.DLT"));
            while (collected.size() < minExpected && System.nanoTime() < deadline) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(200));
                polled.forEach(collected::add);
            }
        }
        return collected;
    }

    private HttpResponse<String> postJson(String path, Object payload) throws Exception {
        String json = mapper.writeValueAsString(payload);
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(5))
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode getJson(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(5))
                .GET()
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), "Unexpected status for GET " + path + ": " + response.body());
        return mapper.readTree(response.body());
    }
}
