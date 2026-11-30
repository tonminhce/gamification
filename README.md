# VNPT e-Invoice Gamification POC — Optimized Stage 2B+

A single Spring Boot application that simulates invoice issuance, publishes `INVOICE_ISSUED` events to Kafka, deduplicates and aggregates them in a RocksDB-backed Kafka Streams topology, and applies idempotent reward deltas to a Redis leaderboard through Lua.

Stack: Java 25 (Virtual Threads), Spring Boot 4.2.0, Spring Kafka 4.2.0, Kafka 4.4.0, Kafka Streams 4.4.0, RocksDB, Redis 7.4, Micrometer/Actuator, Maven, Docker Compose, JUnit 6.1.3 & Testcontainers.

> **For learning & presenting this system:** See [SYSTEM_DESIGN_AND_DEMO_GUIDE.md](SYSTEM_DESIGN_AND_DEMO_GUIDE.md) for a complete architectural breakdown, capacity math, optimization war story, and live 10–15 minute demo playbook.

## Phase 1 — Simple system design

```mermaid
flowchart LR
    C[Client / curl] -->|single hoặc batch| API[Spring Boot REST API]
    API -->|KafkaTemplate.send, key = invoiceId| KP[Kafka Producer]
    KP -->|acks=all| KT[(Kafka: invoice-events, 12 partitions)]
    KT -->|Kafka Streams, EOS_v2, 6 threads| DS[Dedupe processor<br/>RocksDB invoice store]
    DS -->|dedupes invoiceId| WA[Window aggregator<br/>500 ms, RocksDB]
    WA -->|one delta per company per window| KD[(Kafka: company-reward-deltas)]
    KD -->|batch listener, read_committed| LP[Leaderboard projector]
    LP -->|idempotent delta batch| DL[Redis delta Lua]
    DL -->|ZINCRBY per company| ZS[(Redis Sorted Set: leaderboard)]
    API -->|GET endpoints| LS[Leaderboard Service]
    LS -->|ZREVRANGE / ZSCORE / ZCOUNT| ZS
    LS -->|points-to-discount rules| D[Discount calculation]
```

### Event-processing flow

1. `POST /api/invoices/simulate` accepts one invoice; `POST /api/invoices/batch` accepts up to 1,000 invoices.
2. The producer uses `invoiceId` as the Kafka key and returns `202 Accepted` with status `PUBLISHING` after queuing the asynchronous send.
3. Kafka Streams consumes `invoice-events` across 12 partitions with `exactly_once_v2`. The dedupe processor checks an in-heap Bloom filter and then its persistent RocksDB store keyed by `invoiceId`; an existing key is dropped before any aggregation.
4. New invoices are re-keyed to `companyId` and accumulated in a 500 ms event-time window. A wall-clock punctuator emits one `CompanyRewardDelta` per company per completed window to `company-reward-deltas`.
5. The leaderboard projector consumes the delta topic with `isolation.level=read_committed`, deduplicates delta IDs in Redis, coalesces by company, and applies `ZINCRBY` in one recoverable Lua batch.
6. Streams commits input offsets, state-store writes and output records in one Kafka transaction every 500 ms. The projector commits its batch offset only after Redis succeeds; failures redeliver and are absorbed by the delta Set and pending marker.
7. Leaderboard endpoints read Redis Sorted Sets directly. Discounts are calculated from current points.

### Kafka event JSON

```json
{
  "eventId": "83cc8e0e-26c8-4ea2-991d-a997e15b27cf",
  "eventType": "INVOICE_ISSUED",
  "schemaVersion": 1,
  "invoiceId": "INV-1001",
  "companyId": "COMPANY-A",
  "occurredAt": "2026-11-24T13:30:00Z"
}
```

- `eventId` identifies a transport message.
- `invoiceId` is the business idempotency key and the Kafka record key. A redelivery with a different `eventId` still cannot award twice.
- `companyId` is used for window aggregation and delta output. It is intentionally not the input key: dedupe locality follows the invoice identity, so a duplicate invoice always reaches the same Streams task.

### Redis keys

| Key | Type | Purpose |
|---|---|---|
| `einv:{leaderboard}:board` | Sorted Set | Member = `companyId`, score = total points (`{leaderboard}` hash tag ensures single-slot Redis Cluster atomicity; sharded via `{leaderboard-s}` and generation-scoped via `:gen:<gen>` when `app.leaderboard.shards > 1`) |
| `einv:{leaderboard}:active-gen` | String | Global active generation pointer switched in a single atomic Lua CAS (`ACTIVATE_GENERATION_LUA`) across all shards, eliminating mixed-generation cutover reads |
| `einv:{leaderboard}:processed-deltas:{epochDay}` | Set (TTL) | Daily-bucketed delta IDs already applied, with automatic `EXPIRE` |
| `einv:{leaderboard}:projector-checkpoint:{topic}:{partition}` | String (TTL) | Highest applied Kafka offset per shard & partition (tolerates EOS control/abort gaps) |
| `einv:{leaderboard}:delta-batch:{topic}:{partition}` | String JSON (TTL) | Pending leaderboard delta batch with pre-update scores for crash recovery |
| `einv:{leaderboard}:rebuild-lock` | String (PX TTL) | Distributed lock token preventing concurrent projector Lua writes during snapshot capture or rebuild, renewed across all restore/replay phases |
| `einv:dedupe-manifest:{deltaId}` | String JSON (TTL) | Mode C immutable batch manifest binding a deterministic `deltaId`, fencing token, and invoice lifecycle records before Kafka publish |

Exact invoice dedupe & lifecycle state in Mode A/B live in Kafka Streams RocksDB (`WindowStore` 24h by default, or zero-TTL `KeyValueStore` when `app.ledger.lifetime-dedupe-enabled=true`). Mode C (`external-ledger`) stores claims and manifests in `RedisLwtDedupeLedger` / ScyllaDB LWT.

Authoritative discount balances, invoice award claims, and audit history live in shared distributed PostgreSQL (`JdbcAuthoritativeRewardLedger`, default in Stage 3) or local RocksDB (`RocksDbAuthoritativeRewardLedger`), strictly enforcing **Reward Ledger = business truth, Kafka = durable event log, Redis = read projection**.

### Important decisions and trade-offs

- **Kafka-to-Kafka EOS + idempotent Redis projection + Shared Distributed Authoritative Ledger.** Streams uses `exactly_once_v2`; projectors settle batches transactionally into shared PostgreSQL (`JdbcAuthoritativeRewardLedger.settleDeltaBatch`, sorted company `FOR UPDATE` locking + single-tx `ON CONFLICT DO NOTHING`) before updating Redis ZSET projections, so Read API, Projector, and Ingress pods share one source of truth across pod restarts and rebalances (`LeaderboardReconciliationService` detects and repairs Redis projection drift).
- **Invoice Lifecycle State Machine (`InvoiceLifecycleMachine`).** Models per-invoice `status`, monotonic `version`, `netPoints`, and bounded `appliedTxIds` (`businessTransactionId`). Out-of-order `INVOICE_CANCELLED` arriving before `INVOICE_ISSUED` records a zero-point tombstone so delayed issuance produces `0`; `INVOICE_CANCELLED` reverses the exact accumulated `netPoints` (including prior positive/negative `INVOICE_ADJUSTED` events); transport retries with new `eventId`s sharing the same `businessTransactionId` are deduplicated cleanly.
- **Mode C immutable batch manifests & cross-store crash repair.** `ExternalLedgerBatchProcessor` writes `einv:dedupe-manifest:{deltaId}` (including `ManifestInvoiceEntry` lifecycle snapshots) and stages `pending_emit_manifests` BEFORE Kafka send; on crash between Redis `EMIT` and authoritative commit, `DUPLICATE_EMITTED` redelivery and `recoverPendingAuthoritativeCommits()` reconstruct the missing authoritative records from the durable manifest.
- **Configurable durability & bounded compacted WAL Outbox.** Stage 3 defaults to `broker-ack` (`DURABLE`, RPO=0); optional local `OutboxService` bounds heap via FIFO eviction (`max-status-entries`), streams WAL on startup, runs concurrent `CompletableFuture.allOf` batch relay, and periodically compacts completed entries. Production multi-node deployments pair this with `deploy/postgres/reward_ledger_schema.sql` and Debezium CDC.
- **Lag-aware ingress admission control.** `InvoiceEventPublisher` enforces a bounded `Semaphore`, `PublishCircuitBreaker`, and `IngressBackpressureGuard` (off-hot-path consumer lag & queue-age polling) returning `503 Service Unavailable` with dynamic `Retry-After`.
- **Two-stage reward pipeline with optional company repartitioning.** By default, `WindowAggregatorProcessor` performs partition-local partial aggregation per 500 ms window (using a `TreeMap` + deterministic `deltaId = partition:windowStart:companyId:seq`) without doubling Kafka I/O; setting `app.streams.repartition-by-company=true` enables full global window aggregation across partitions.
- **Minimal DLT & future-skew quarantine.** Null tombstones, invalid event types/fields, expired timestamps (`EXPIRED_INVOICE_TIMESTAMP`), future timestamps beyond `maxFutureSkewMs` (`FUTURE_TIMESTAMP_SKEW`), and `INVOICE_COMPANY_CONFLICT` duplicates are routed into `invoice-events.DLT`; invalid deltas go to `company-reward-deltas.DLT`.
- **Zero-downtime global generation shadow rebuild & per-(shard, partition) checkpoints.** `LeaderboardSnapshotService` verifies Kafka retention against barriers (`DataLossDetectedException` / `IncompleteReplayException`), persists and replays exact `(shardId, partition)` checkpoint vectors (`shardPartitionOffsets`) so skewed shard watermarks never double-count, cuts over single-shard rebuilds via `SWAP_SHADOW_TO_LIVE_LUA` and 16-shard clusters via single atomic `ACTIVATE_GENERATION_LUA` (`active-gen` pointer + instant `/rollback` retention), while each request binds one generation end-to-end.
- **Tuned RocksDB off-heap cache, lifetime mode & partition-change guard.** `HighThroughputRocksDBConfig` configures shared `LRUCache`, 16 KB blocks, native SST Bloom filters, and `LZ4` compression; `RewardStreamsConfig` fails closed on startup if `invoice-events` partition count changes while local RocksDB state exists.
- **Multi-shard Redis Cluster scaling & async SWR Top-N cache.** Setting `app.leaderboard.shards > 1` routes companies via FNV-1a across independent Redis Cluster slots with scatter-gather `top()`/`rank()`, and `LeaderboardService.top()` uses asynchronous Virtual Thread stale-while-revalidate while binding `active-gen` once per request.
- **Fail-closed API & transport security.** `SimulationInvoiceController` (`/api/invoices/simulate`) is disabled in Stage 3; `ApiSecurityFilter` enforces service/tenant tokens, optional HMAC-SHA256 replay protection, cross-tenant checks, and per-caller rate limiting; `SnapshotController` rejects placeholder admin tokens (`401`); `KafkaSecurityConfigHelper` propagates Kafka TLS/SASL settings cleanly.

## Phase 2 — Complete working implementation

### Project structure

```text
.
├── pom.xml
├── docker-compose.yml
├── README.md
├── SYSTEM_DESIGN_AND_DEMO_GUIDE.md
├── INTERVIEW.md
├── DEEP_RESEARCH_1M_EVENTS_ARCHITECTURE.md
├── .gitignore
├── scripts/
│   ├── KafkaLoadProducer.java
│   ├── RestLoadProducer.java
│   ├── Stage3LoadBenchmark.java
│   └── load-test.mjs
├── deploy/
│   ├── docker-compose.stage3-cluster.yml
│   ├── k8s/gamification-stage3.yaml
│   ├── monitoring/
│   │   ├── gamification-alerts.yml
│   │   └── prometheus.yml
│   └── scylla/schema.cql
├── docs/
│   ├── benchmark-results.json
│   ├── adr/0001-million-event-architecture.md
│   └── roadmap/1m-events-roadmap.md
└── src/
    ├── main/
    │   ├── java/com/vnpt/einvoice/gamification/
    │   │   ├── GamificationApplication.java
    │   │   ├── api/
    │   │   │   ├── ApiErrorResponse.java
    │   │   │   ├── CompanySummaryResponse.java
    │   │   │   ├── DiscountResponse.java
    │   │   │   ├── InvoiceAcceptedResponse.java
    │   │   │   ├── InvoiceBatchAcceptedResponse.java
    │   │   │   ├── InvoiceBatchRequest.java
    │   │   │   ├── InvoiceSimulationRequest.java
    │   │   │   ├── LeaderboardEntry.java
    │   │   │   ├── LeaderboardResponse.java
    │   │   │   ├── PointsResponse.java
    │   │   │   └── RankResponse.java
    │   │   ├── config/
    │   │   │   ├── HighThroughputRocksDBConfig.java
    │   │   │   ├── KafkaConfig.java
    │   │   │   └── RewardStreamsConfig.java
    │   │   ├── event/
    │   │   │   ├── CompanyRewardDelta.java
    │   │   │   ├── EventValidation.java
    │   │   │   └── InvoiceIssuedEvent.java
    │   │   ├── exception/
    │   │   │   ├── ApiExceptionHandler.java
    │   │   │   ├── EventPublishException.java
    │   │   │   └── OverloadException.java
    │   │   ├── invoice/
    │   │   │   ├── InvoiceController.java
    │   │   │   ├── InvoiceEventPublisher.java
    │   │   │   └── PublishCircuitBreaker.java
    │   │   ├── leaderboard/
    │   │   │   ├── CompanyController.java
    │   │   │   ├── DiscountService.java
    │   │   │   ├── LeaderboardApplyService.java
    │   │   │   ├── LeaderboardController.java
    │   │   │   ├── LeaderboardKeyspace.java
    │   │   │   ├── LeaderboardProjector.java
    │   │   │   └── LeaderboardService.java
    │   │   ├── ledger/
    │   │   │   ├── DedupeLedger.java
    │   │   │   ├── ExternalLedgerBatchProcessor.java
    │   │   │   └── RedisLwtDedupeLedger.java
    │   │   ├── metrics/
    │   │   │   └── RewardMetrics.java
    │   │   ├── snapshot/
    │   │   │   ├── LeaderboardSnapshot.java
    │   │   │   ├── LeaderboardSnapshotService.java
    │   │   │   └── SnapshotController.java
    │   │   └── streams/
    │   │       ├── DedupeProcessor.java
    │   │       ├── RewardTopology.java
    │   │       └── WindowAggregatorProcessor.java
    │   └── resources/
    │       ├── application.yml
    │       ├── application-stage3.yml
    │       └── scripts/
    │           ├── apply_delta_batch.lua
    │           ├── claim_invoice_lwt.lua
    │           └── rank_and_score.lua
    └── test/java/com/vnpt/einvoice/gamification/
        ├── GamificationEndToEndIntegrationTest.java
        ├── Stage3ChaosAndRebuildIntegrationTest.java
        ├── config/
        │   ├── HighThroughputRocksDBConfigTest.java
        │   └── RewardStreamsConfigTest.java
        ├── exception/ApiExceptionHandlerTest.java
        ├── invoice/
        │   ├── InvoiceEventPublisherTest.java
        │   └── PublishCircuitBreakerTest.java
        ├── leaderboard/
        │   ├── DiscountServiceTest.java
        │   ├── LeaderboardApplyServiceIntegrationTest.java
        │   ├── LeaderboardKeyspaceTest.java
        │   ├── LeaderboardProjectorTest.java
        │   └── LeaderboardServiceTest.java
        ├── ledger/
        │   ├── ExternalLedgerProcessorIntegrationTest.java
        │   └── RedisLwtDedupeLedgerIntegrationTest.java
        └── streams/RewardTopologyTest.java
```

### Core implementation map

| Concern | File |
|---|---|
| Producer settings, topics, DLT, `KafkaSecurityConfigHelper` | `src/main/resources/application.yml`, `application-stage3.yml`, `KafkaConfig.java`, `KafkaSecurityConfigHelper.java` |
| Input validation, lifecycle state machine, outbox WAL, lag guard, `CircuitBreaker` | `EventValidation.java`, `InvoiceIssuedEvent.java`, `InvoiceLifecycleMachine.java`, `InvoiceEventPublisher.java`, `OutboxService.java`, `IngressBackpressureGuard.java`, `PublishCircuitBreaker.java` |
| Production (`/ingest`, `/batch`, `/adjust`, `/cancel`) vs simulation ingress & security filter | `InvoiceController.java`, `InvoiceAdjustmentRequest.java`, `SimulationInvoiceController.java`, `ApiSecurityFilter.java`, `ApiSecurityProperties.java` |
| Streams runtime, partition guard, `EOS_v2`, RocksDB tuning | `RewardStreamsConfig.java`, `HighThroughputRocksDBConfig.java` |
| Topology, lifetime/window lifecycle state, DLT, optional company repartition | `RewardTopology.java`, `DedupeProcessor.java`, `WindowAggregatorProcessor.java` |
| Pluggable ledger SPI, fenced manifest processor & Redis CAS | `DedupeLedger.java`, `ExternalLedgerBatchProcessor.java`, `RedisLwtDedupeLedger.java`, `claim_invoice_lwt.lua` |
| Shared PostgreSQL & batched RocksDB authoritative ledger & company settlement API | `AuthoritativeRewardLedger.java`, `JdbcAuthoritativeRewardLedger.java`, `RocksDbAuthoritativeRewardLedger.java`, `CompanyController.java` |
| Generation-scoped sharded cluster keyspace, Lua projector, SWR & reconciliation | `LeaderboardKeyspace.java`, `LeaderboardApplyService.java`, `LeaderboardProjector.java`, `LeaderboardService.java`, `LeaderboardReconciliationService.java` |
| Global `active-gen` cutover, shard-partition checkpoint vector, rollback & admin auth | `LeaderboardSnapshotService.java`, `LeaderboardSnapshot.java`, `SnapshotController.java` |
| Stage 3 RF3 64-partition cluster, K8s + PostgreSQL StatefulSet, CDC, Kafka ACLs & alerts | `deploy/docker-compose.stage3-cluster.yml`, `deploy/k8s/gamification-stage3.yaml`, `deploy/postgres/reward_ledger_schema.sql`, `deploy/cdc/debezium-outbox-connector.json`, `deploy/kafka/acls-and-tls.sh`, `deploy/scylla/schema.cql`, `deploy/monitoring/` |
| Full E2E, PostgreSQL 16 distributed multi-shard integration, V3 hardening & unit suites | `V3DistributedPostgresAndMultiShardIntegrationTest.java`, `V3ArchitectureHardeningTest.java`, `Stage3ChaosAndRebuildIntegrationTest.java`, `ExternalLedgerProcessorIntegrationTest.java`, `RedisLwtDedupeLedgerIntegrationTest.java`, `LeaderboardApplyServiceIntegrationTest.java`, `GamificationEndToEndIntegrationTest.java` |

### Lua scripts

- `src/main/resources/scripts/apply_delta_batch.lua`: `rebuild-lock` fencing, partition offset checkpointing, daily-bucketed TTL delta Sets, signed company coalescing with zero floor (`math.max(0, ...)`), and `PENDING` crash recovery.
- `src/main/resources/scripts/claim_invoice_lwt.lua`: atomic Redis CAS transitions (`CLAIM`, `BIND_DELTA` with strict `storedSource == sourceId`, `MARK_EMITTED`, `REBIND_UNMANIFESTED`, `RELEASE`) supporting fenced manifest batch deduplication in `external-ledger` mode.
- `src/main/resources/scripts/rank_and_score.lua`: single-RTT atomic `ZSCORE` + `ZCOUNT` for competition rank and `/summary`.

Both `apply_delta_batch.lua` and `rank_and_score.lua` execute via `EVALSHA` (using `{leaderboard}` or `{leaderboard:s<N>}` Redis Cluster hash tags). Exact invoice dedupe lives in Kafka Streams RocksDB (`WindowStore` or zero-TTL `KeyValueStore` when `lifetime-enabled=true`), or in `RedisLwtDedupeLedger` via `ExternalLedgerBatchProcessor` when `app.dedupe.mode=external-ledger`.

## Phase 3 — Local testing

### 1. Start Kafka and Redis

```bash
docker compose up -d --wait
docker compose ps
```

Expected: both `einvoice-poc-kafka` and `einvoice-poc-redis` are healthy.

If ports 6379, 9092 or 8080 are already used by another stack, run the POC on isolated ports:

```bash
KAFKA_PORT=19092 REDIS_PORT=16379 docker compose up -d --wait
```

### 2. Start the Spring Boot application

On macOS with JDK 25 installed:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
mvn spring-boot:run
```

For the isolated-port setup:

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:19092 REDIS_PORT=16379 \
mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=18080
```

The application creates `invoice-events` and `company-reward-deltas` with 12 partitions, starts a 6-thread Kafka Streams topology (application id `einvoice-reward-streams`) and a 12-listener projector consumer group. Streams creates its internal changelog topics on first start. If the topics already exist with fewer partitions, recreate them or increase the partition count before running.

### 3. Simulate an invoice

```bash
curl -i -X POST http://localhost:8080/api/invoices/simulate \
  -H 'Content-Type: application/json' \
  -d '{"invoiceId":"INV-1001","companyId":"COMPANY-A"}'
```

Expected status: `202 Accepted`.

```json
{
  "invoiceId": "INV-1001",
  "companyId": "COMPANY-A",
  "eventId": "f48add94-77d5-441f-aefd-f0133fa87169",
  "status": "PUBLISHING"
}
```

`eventId` changes on every request. `PUBLISHING` means the API queued the asynchronous Kafka send; it does not mean points are already visible.

### 4. Simulate a batch

```bash
curl -i -X POST http://localhost:8080/api/invoices/batch \
  -H 'Content-Type: application/json' \
  -d '{"invoices":[{"invoiceId":"INV-1001","companyId":"COMPANY-A"},{"invoiceId":"INV-1002","companyId":"COMPANY-A"}]}'
```

Expected:

```json
{"acceptedCount":2,"status":"PUBLISHING"}
```

### 5. Query the leaderboard

```bash
curl -s 'http://localhost:8080/api/leaderboard/top?limit=10'
```

Expected after the first event:

```json
{
  "limit": 10,
  "entries": [
    {"rank": 1, "companyId": "COMPANY-A", "points": 10}
  ]
}
```

### 6. Verify points and rank

```bash
curl -s http://localhost:8080/api/companies/COMPANY-A/points
curl -s http://localhost:8080/api/companies/COMPANY-A/rank
curl -s http://localhost:8080/api/companies/UNKNOWN/points
curl -s http://localhost:8080/api/companies/UNKNOWN/rank
```

Expected:

```json
{"companyId":"COMPANY-A","points":10}
{"companyId":"COMPANY-A","rank":1}
{"companyId":"UNKNOWN","points":0}
{"companyId":"UNKNOWN","rank":null}
```

### 7. Verify discount tiers

Unit tests cover every boundary. To exercise the API end to end, issue 10, 50, and 100 unique invoices:

```bash
seq 1 10 | xargs -P 10 -I{} curl -fsS -o /dev/null \
  -X POST http://localhost:8080/api/invoices/simulate \
  -H 'Content-Type: application/json' \
  -d '{"invoiceId":"INV-TIER-100-{}","companyId":"TIER-100"}'

seq 1 50 | xargs -P 20 -I{} curl -fsS -o /dev/null \
  -X POST http://localhost:8080/api/invoices/simulate \
  -H 'Content-Type: application/json' \
  -d '{"invoiceId":"INV-TIER-500-{}","companyId":"TIER-500"}'

seq 1 100 | xargs -P 20 -I{} curl -fsS -o /dev/null \
  -X POST http://localhost:8080/api/invoices/simulate \
  -H 'Content-Type: application/json' \
  -d '{"invoiceId":"INV-TIER-1000-{}","companyId":"TIER-1000"}'
```

Wait until consumer lag is zero:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group einvoice-gamification
```

Then query:

```bash
curl -s http://localhost:8080/api/companies/TIER-100/discount
curl -s http://localhost:8080/api/companies/TIER-500/discount
curl -s http://localhost:8080/api/companies/TIER-1000/discount
```

Expected:

```json
{"companyId":"TIER-100","points":100,"discountPercent":5}
{"companyId":"TIER-500","points":500,"discountPercent":10}
{"companyId":"TIER-1000","points":1000,"discountPercent":15}
```

### 8. Prove duplicate invoice events do not add points

```bash
curl -s -X POST http://localhost:8080/api/invoices/simulate \
  -H 'Content-Type: application/json' \
  -d '{"invoiceId":"INV-1001","companyId":"COMPANY-A"}'
```

Wait until the 500 ms window flush and the projector have run (normally under two seconds), then:

```bash
curl -s http://localhost:8080/api/companies/COMPANY-A/points
docker compose exec -T redis redis-cli ZSCORE 'einv:{leaderboard}:board' COMPANY-A
```

Both values remain `10`. The Kafka event is new, but the invoice ID already exists in the Streams dedupe store.

### 9. Test concurrent duplicate processing

```bash
seq 1 100 | xargs -P 20 -I{} curl -fsS -o /dev/null \
  -X POST http://localhost:8080/api/invoices/simulate \
  -H 'Content-Type: application/json' \
  -d '{"invoiceId":"INV-CONCURRENT-100","companyId":"COMPANY-C"}'
```

Wait for the window flush and projector, then:

```bash
curl -s http://localhost:8080/api/companies/COMPANY-C/points
```

Expected: `{"companyId":"COMPANY-C","points":10}`.

`RewardTopologyTest` also feeds duplicate invoice IDs into the topology and asserts that only one delta is emitted. The live restart test replays an invoice that was processed before an application restart and confirms no new delta and no extra points.

### 10. Run automated tests

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
mvn test
```

Expected: **131 automated tests** across 25 test classes (`mvn test` / `mvn clean package`, with `--enable-native-access=ALL-UNNAMED` on JDK 25), 0 failures, 0 errors:
- `V3DistributedPostgresAndMultiShardIntegrationTest` (Testcontainers real PostgreSQL 16 + Kafka 4.4.0 + Redis 7.4): verifies independent Projector vs Read API instances sharing `JdbcAuthoritativeRewardLedger` with batched `settleDeltaBatch`, zero-downtime 16-shard global `active-gen` pointer cutover + instant rollback under concurrent traffic, exact `(shardId, partition)` skewed checkpoint replay without double-counting, and automatic Redis drift reconciliation from PostgreSQL truth.
- `V3ArchitectureHardeningTest`: verifies `InvoiceLifecycleMachine` across both 24h `WindowStore` and lifetime `KeyValueStore` modes (out-of-order `CANCELLED -> ISSUED` yields `0`, adjustment retries with stable `businessTransactionId` + monotonic `invoiceVersion`, full net reversal `-15` after `+10 + 5`), Mode C `DUPLICATE_EMITTED` manifest crash recovery + `recoverPendingAuthoritativeCommits()`, bounded-memory compacted `OutboxService`, and `LeaderboardReconciliationService`.
- `Stage3ChaosAndRebuildIntegrationTest` (Testcontainers real Kafka 4.4.0 + Redis 7.4): `read_committed` handling of aborted Kafka transactions + offset gaps, disaster Redis `FLUSHDB` + zero-downtime shadow snapshot/barrier suffix rebuild, cold Kafka retention rebuild, `X-Admin-Token` auth gating (`401`/`403`), distributed `rebuild-lock` fencing, and batched `BROKER_ACK` durability mode.
- `ExternalLedgerProcessorIntegrationTest` (Testcontainers Kafka + Redis): full pipelined `ExternalLedgerBatchProcessor` flow (`claimBatch` -> immutable manifest -> `company-reward-deltas` `acks=all` -> `markEmittedBatch` -> Redis leaderboard) with `RewardStreamsConfig` disabled (`app.dedupe.mode=external-ledger`, zero local RocksDB state), verifying duplicate replay, company conflict quarantine, and `IN_FLIGHT_CLAIMED_BY_OTHER` retry safety.
- `RedisLwtDedupeLedgerIntegrationTest` (Testcontainers Redis 7.4): single and pipelined batch `CLAIMED -> EMITTED` Lua CAS, strict `storedSource == sourceId` ownership fencing, manifest recovery, uncommitted offset/expired lease recovery, and conflict quarantine.
- `GamificationEndToEndIntegrationTest` (Testcontainers real Kafka 4.4.0 + Redis 7.4 + full Spring Boot HTTP server): REST single/batch, competition ranking, discount tiers, duplicate replay, company conflict quarantine to DLT, poison-pill resilience, `kafkaStreams` Actuator health component, path-variable & `@Pattern` validation, and live Micrometer metrics.
- `LeaderboardApplyServiceIntegrationTest` (Testcontainers Redis 7.4): `{leaderboard}` cluster-tagged multi-day bucketed TTL Sets, offset checkpoint gap tolerance, `rebuild-lock` fencing, atomic `PENDING` crash recovery & partial mismatch rollback rejection, zero-points Lua guard, and atomic 1-RTT `rank_and_score.lua`.
- `RewardTopologyTest` & `RewardStreamsConfigTest`: bounded 24h & zero-TTL `LIFETIME_STORE` dedupe, signed reversals/adjustments (`INVOICE_CANCELLED`, `INVOICE_ADJUSTED`), null tombstones, mismatched key, expired-timestamp & future-timestamp skew DLT routing, conflict quarantine, optional `repartitionByCompany`, startup partition-count change guard, 12-bucket Bloom + bounded warmup fallback, and conditional disabling of `RewardStreamsConfig` in `external-ledger` mode.
- Unit suites covering `LeaderboardSnapshotServiceTest` (fail-closed `DataLossDetectedException`, `IncompleteReplayException`, shadow swap, lock renewal, multi-shard snapshots), `SnapshotControllerTest` (placeholder token rejection), `ExternalLedgerBatchProcessorTest` (manifest recovery & fencing aborts), `AuthoritativeRewardLedgerAndReversalTest`, `ShardedLeaderboardTest` & `LeaderboardKeyspaceTest`, `LeaderboardServiceTest` (async Virtual Thread SWR & stale bypass), `ApiSecurityAndControllerTest` (HMAC, tenant isolation, simulation gating, rate limit), `InvoiceEventPublisherTest` (outbox WAL & lag backpressure), `PublishCircuitBreakerTest`, `HighThroughputRocksDBConfigTest`, `KafkaConfigTest`, `LeaderboardProjectorTest`, `LeaderboardApplyServiceTest`, `DiscountServiceTest`, and `ApiExceptionHandlerTest`.

### 11. Run the performance benchmark

Run from the project root. These commands delete all keys in the local POC Redis instance; do not point them at shared Redis.

#### Stage 2B direct Kafka benchmark

This publishes 1,000,000 unique events with the same JSON serializer and key contract (`invoiceId`) as the application, waits for every producer acknowledgment and all 10,000,000 points, then measures leaderboard p95. The output also reports the backlog at producer end and the drain rate.

```bash
mvn -q package
mvn -q dependency:build-classpath -Dmdep.outputFile=/tmp/gamification-classpath.txt
docker compose exec -T redis redis-cli FLUSHDB

java -cp "target/classes:$(cat /tmp/gamification-classpath.txt)" \
  scripts/KafkaLoadProducer.java 1000000 20 localhost:19092 invoice-events http://localhost:18080
```

A short 100,000-event run is still useful as a smoke test, but it overstates the fixed window/drain latency and is not the gate measurement.

Use `localhost:9092` and `http://localhost:8080` for the default ports.

#### REST end-to-end and duplicate benchmark

```bash
docker compose exec -T redis redis-cli FLUSHDB

TOTAL=10000 \
CONCURRENCY=100 \
COMPANIES=20 \
DUPLICATES=1000 \
LATENCY_SAMPLES=200 \
node scripts/load-test.mjs
```

The Node script publishes 10,000 unique invoice requests, waits for all points and zero Kafka lag, measures 200 leaderboard requests, republishes 1,000 existing invoice IDs, and fails if total points changed.

A bounded Java HTTP client is also available for cross-checking the Node client's ingress ceiling:

```bash
docker compose exec -T redis redis-cli FLUSHDB

java -cp "target/classes:$(cat /tmp/gamification-classpath.txt)" \
  scripts/RestLoadProducer.java 10000 200 20
```

### Measured local POC results

Environment: macOS arm64, Docker Desktop 29.7.2, Temurin Java 25.0.3, local single-node Kafka 4.4.0 and Redis 7.4 with AOF. The machine was also running other containers, so throughput variance was high.

A 100,000-event run is dominated by the fixed 500 ms window and projection drain, so the gate is measured with 1,000,000 unique events per run. Each run starts with an empty Redis and produces 10,000,000 expected points.

| Metric | Target | Optimized Pipeline (Current `HEAD`) |
|---|---:|---:|
| Direct Kafka 1M end-to-end events/s (3 runs) | 100,000 | **99,746.53 / 138,627.96 / 98,800.41** |
| Pipeline backlog drain rate | — | **175,548.56 – 201,675.94 events/s** |
| REST batch (500k events, 1,000/req) | — | **142,788.10 accepted/s**, **96,606.04 E2E/s**, **1.05 ms p95** |
| Leaderboard p95 (post-drain) | ~5 ms | **0.27 – 0.62 ms** (Direct) / **1.05 ms** (REST batch) |
| Leaderboard p95/p99 under concurrent write load | — | **13.55 – 17.19 ms p95** / **30.18 – 37.59 ms p99** (5.6k–7.0k read samples) |
| Bloom filter negative-cache accuracy (3.61M keys) | — | **3,609,996 skips / 4 false positives (99.9999%)** |
| Redis write compression (3.61M events) | — | **64,037 deltas → 1,968 Lua batches (1,834:1)** |
| RocksDB footprint (3.61M keys, LZ4) | — | **31 MB on disk** |
| Graceful restart & state restore (3.61M keys) | — | **30.41 s** (`33.97 s` earlier) `REBALANCING → RUNNING`; replay & conflict added **0 pts**, fresh invoice awarded **10 pts** |
| Under-load leaderboard p95 (post-hardening, Top-100 cache) | — | **3.54 – 8.32 ms p95** across 17.9k–24.0k concurrent reads (`0.29 – 1.06 ms` post-drain; `3,609,997 / 3,610,000` Bloom skips = **99.9999%**, `32 MB` RocksDB) |
| Automated JUnit + Testcontainers E2E & Stage 3 Chaos | — | **78/78 passed** (`-Xlint:unchecked` & `-showWarnings` clean) |

#### Stage 3 Engineering Suite verification (post-Architect hardening + live drills)

Using `scripts/Stage3LoadBenchmark.java` (Benchmark Contract reporting `offered / accepted / durable / processed / applied` rates, freshness probes, concurrent reads, and `droppedIterations`) plus `POST /api/admin/snapshots` & `/rebuild` (gated by `X-Admin-Token`):

| Stage 3 Mode / Drill | Measured Rate & Latency | Correctness / Recovery Proof |
|---|---|---|
| **Mode A:** `async` + `streams-rocksdb` (300k, 1,000/req) | **272.9k offered/s**, **277.4k accepted/s**, **133.2k durable/s**, **131.1k applied/s**, `0.29 ms` post-drain P95, `27.83 ms` under-load P95 (`1.50 ms` P50, `66.59 ms` P99 across 1,476 reads), `1,271.5 ms` freshness P50/P95 | `0` 503s, `0` dropped iterations, `3,000,010` exact points, `5,000` duplicates = 0 pts |
| **Admin Auth + Snapshot + `FLUSHDB` + Kafka Suffix Rebuild** | `401` unauthenticated, `403` wrong `X-Admin-Token`; `1,112 ms` rebuild RTO (`12` partitions, `4,414` delta markers, `120` suffix records, distributed `rebuild-lock`) | `3,000,010` snapshot + `10,000` suffix -> wiped to `0` -> rebuilt to **exact `3,010,010`** (`21` companies) |
| **Mode B:** Batched `broker-ack` (`RPO=0`, `acks=all`, 200k) | **73.4k offered/s**, **74.1k durable accepted/s**, **51.4k durable/s**, **50.9k applied/s**, `1.36 ms` post-drain P95, `30.55 ms` under-load P95 (`53.3k–64.0k applied/s` pre-hardening warm runs) | Virtual Threads pay 1 broker RTT per 1,000 invoices; `2,000,020` exact pts (`2,000` duplicates = 0 pts) |
| **Mode C:** Pipelined `external-ledger` (`ExternalLedgerBatchProcessor`, 100k) | **180.5k accepted/s**, **31.4k applied/s** (`~7x` faster than unpipelined `4.5k/s`), `217.5 ms` freshness P50 (`1,174.8 ms` P95), `1.43 ms` post-drain P95, `13.43 ms` under-load P95 (`1.36 ms` P50) | Zero local RocksDB state (`RewardStreamsConfig` disabled), `1,000,020` exact pts, `5,000` duplicates = 0 pts |

Cluster production manifests (`deploy/docker-compose.stage3-cluster.yml` 3-broker RF3 64-partition Kafka KRaft, `deploy/k8s/gamification-stage3.yaml` split across `gamification-api` / `gamification-streams` / `gamification-projector` Deployments/StatefulSet/HPA, `deploy/monitoring/` Prometheus rules, `deploy/scylla/schema.cql`, and `src/main/resources/application-stage3.yml`) are ready for multi-node 300k/1M sustained hardware soak testing.

Across the three final 1M-event direct Kafka runs (concurrent with 8 HTTP leaderboard reader threads on the same Apple M4 host), end-to-end throughput measured `99,746.53`, `138,627.96`, and `98,800.41` events/s with pipeline backlog drain rates of `175k–201k` events/s, while a 500,000-event REST batch run measured `142,788.10` accepted events/s and `96,606.04` E2E events/s. Post-drain leaderboard p95 stayed at `0.27–1.05 ms` and under-load concurrent read p95 improved to `13.55–17.19 ms`.

Tuning history on the same architecture: Kafka 4.1.0 broker crashed the Streams client with KAFKA-19888; Kafka 4.4.0 fixed it. Raising commit interval from 100 ms to 500 ms reduced transaction overhead while keeping freshness under 1 s; adding a cross-DB RocksDB `WriteBufferManager` caused tiny SST flush stalls (~83 events/s) and was removed in favor of a shared 256 MB `LRUCache` + per-store memtables + `LZ4` compression; adding `O(ready)` `TreeMap` window indexing, single-flight Top-N micro-caching, and batch-level permit release lifted drain throughput to >200k/s and REST batch acceptance to 142k–195k/s.

The 15-minute sustained gate and dedicated multi-node 10,000 reads/s cluster test from the roadmap are **not** proven by these single-host Docker runs; what is proven is sustained ~100k–138k/s E2E bursts, ~200k/s pipeline drain, exact point totals, conflict/DLT routing, and clean restart state recovery.

#### V3 Shared Distributed Ledger & 100k Zipf Benchmark Matrix (`2026-11-30`)

Measured locally on shared macOS Docker Desktop CPU (`Kafka 4.4.0` + `Redis 7.4` + `PostgreSQL 16`, running concurrently with existing host containers) using [scripts/Stage3LoadBenchmark.java](scripts/Stage3LoadBenchmark.java):

| V3 Profile | Measured Throughput & Latency | Correctness / Settlement Parity |
|---|---|---|
| **V3 POC Baseline:** `async` + RocksDB 24h + 1 shard (20 companies, 200k) | **75.5k accepted/s**, **16.5k applied/s**, `2.87 ms` post-drain P95 (`4.72 ms` P99), `46.38 ms` under-load P95 (`5,244` reads) | `0` dropped, `2,000,010` exact points, `2,000` duplicate replay = 0 pts |
| **V3 Stage 3 Production:** `broker-ack` + PostgreSQL 16 `JdbcAuthoritativeRewardLedger` + lifetime dedupe + 16 Redis shards + `ApiSecurityFilter` (20 companies, 200k) | **55.0k durable accepted/s**, **18.7k applied/s**, `5.51 ms` post-drain P95 (`11.69 ms` P99), `117.90 ms` under-load P95 (`2,275` reads) | `0` dropped, `2,000,020` exact points, **`sampledSettlementMaxDrift = 0`** (PostgreSQL vs 16-shard Redis), `2,000` duplicates verified |
| **V3 High-Cardinality + Zipf:** Stage 3 full production flags (`100,000` active companies, 80/5 Zipf hot-company skew, 200k) | **29.9k durable accepted/s**, **9.5k applied/s**, `1.57 ms` post-drain P95 (`3.57 ms` P99), `142.56 ms` under-load P95 (`3,121` reads) | `0` dropped, `2,000,020` exact points, **`sampledSettlementMaxDrift = 0`**, `1,500` duplicates counted within 20s replay poll window |

Full machine-readable output: `docs/benchmark-results.json` (`stage3V3DistributedLedger`).

### Remaining bottlenecks and next scaling steps

- Exact invoice dedupe lives either in partition-local RocksDB (`WindowStore` bounded by `app.dedupe.retention-ms` or `LIFETIME_STORE` zero-TTL `KeyValueStore` with `InvoiceLifecycleMachine`) or in external LWT (`external-ledger` mode backed by Redis/ScyllaDB + `DeltaManifest` recovery). Mode A/B fails closed on startup if `invoice-events` partition counts change while local RocksDB state exists; scaling partitions without downtime requires switching to `external-ledger` or performing controlled dual-write migration.
- `company-reward-deltas` defaults to partition-local pre-aggregation per 500 ms window to avoid doubling Kafka I/O; setting `app.streams.repartition-by-company=true` enables full global per-company aggregation when cross-partition coalescing outweighs extra network I/O.
- Redis Sorted Set writes scale horizontally across Redis Cluster slots via `app.leaderboard.shards > 1` with single atomic `active-gen` pointer cutovers, while authoritative settlement uses shared PostgreSQL (`JdbcAuthoritativeRewardLedger` batched `settleDeltaBatch`, HA CloudNativePG + read replicas recommended at 100k+ cardinality/s, backed by `LeaderboardReconciliationService`).
- On a single Docker host, producer, Spring Boot, Kafka broker, PostgreSQL, and Redis share CPU. Stage 3 scaling — 64–128 partitions across multi-broker RF3 Kafka, external LWT ledger, dedicated Redis HA & PostgreSQL HA, multi-pod chaos failover drills, and a sustained 30-minute 1M/s run — is detailed in `DEEP_RESEARCH_1M_EVENTS_ARCHITECTURE.md` and `docs/roadmap/1m-events-roadmap.md`.

## Validation and error behavior

- Blank, invalid (`^[A-Za-z0-9._-]+$`, max 64 chars via `EventValidation`), oversized request fields, empty/oversized batches, or zero-delta `INVOICE_ADJUSTED` events return `400`.
- Malformed JSON, a non-numeric `limit`, and `limit` outside 1–100 return `400`.
- A non-JSON content type returns `415`.
- When API security (`app.security.enabled`) or admin token (`app.admin.token`) is enabled, missing/placeholder credentials return `401`, invalid tokens, expired HMAC timestamps, mismatched signatures, or cross-tenant requests return `403`, and per-caller rate limit breaches return `429` (`Retry-After`).
- `SimulationInvoiceController` (`/api/invoices/simulate`) is disabled (`404`/`403`) in Stage 3 when `app.ingress.simulation-enabled=false`.
- Saturated ingestion (`max-in-flight` exceeded), open circuit breaker, consumer lag/queue-age backpressure breach, or Kafka producer rejection returns `503` with dynamic `Retry-After`.
- Snapshot rebuild fails closed with `422 Unprocessable Entity` (`DataLossDetectedException`) if Kafka earliest offsets already passed the snapshot barrier (unless explicitly overridden with `allowDataGap=true`), or `503 Service Unavailable` (`IncompleteReplayException`) if replay finishes with unassigned/remaining partitions.
- The API queues Kafka publishing asynchronously in `async` mode (`PUBLISHING`) or awaits `CompletableFuture.allOf(...)` / WAL outbox persistence per batch in `broker-ack` mode (`DURABLE`, RPO=0).
- Redis read failure returns `503`.
- Projector Redis failure is not committed. The projector retries the full batch until processing succeeds and increments error/failure counters; invalid deltas in `company-reward-deltas` are dead-lettered to `company-reward-deltas.DLT`.
- The projector consumes with `isolation.level=read_committed`, so aborted Streams transactions are not applied.
- Null tombstones, invalid event types/fields, `EXPIRED_INVOICE_TIMESTAMP`, `FUTURE_TIMESTAMP_SKEW`, and `INVOICE_COMPANY_CONFLICT` duplicates are routed by the topology to `invoice-events.DLT`; malformed JSON poison pills are logged and skipped via `LogAndContinueExceptionHandler` (and out-of-range timestamps via `LogAndSkipOnInvalidTimestamp`) so the pipeline never stalls.

## Shutdown

```bash
# Stop the application with Ctrl+C.
docker compose down
```

`docker compose down` preserves the named Redis AOF volume. Use `docker compose down -v` only when you intentionally want to delete Kafka container data, consumer offsets, and the Redis volume.
