package com.vnpt.einvoice.gamification.streams;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.EventValidation;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.ledger.DedupeLedger;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowBytesStoreSupplier;
import org.apache.kafka.streams.state.internals.RocksDbWindowBytesStoreSupplier;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;

public final class RewardTopology {

    static final String DEDUPE_PROCESSOR = "invoice-dedupe";
    static final String REKEY_BY_COMPANY = "rekey-by-company";
    static final String AGGREGATOR_PROCESSOR = "company-window-aggregate";
    static final String CONFLICT_DLT_SINK = "conflict-dlt-sink";
    static final long DEFAULT_RETENTION_MS = Duration.ofHours(24).toMillis();
    static final int DEFAULT_BLOOM_EXPECTED = 4_000_000;
    static final long MIN_SEGMENT_INTERVAL_MS = 60_000L;

    private RewardTopology() {
    }

    public static Topology build(String sourceTopic, String deltaTopic, String dltTopic) {
        return build(
                sourceTopic,
                deltaTopic,
                dltTopic,
                DEFAULT_RETENTION_MS,
                DEFAULT_BLOOM_EXPECTED,
                WindowAggregatorProcessor.DEFAULT_WINDOW_MS,
                WindowAggregatorProcessor.DEFAULT_PUNCTUATION_MS,
                RewardMetrics.noop()
        );
    }

    public static Topology build(
            String sourceTopic,
            String deltaTopic,
            String dltTopic,
            long dedupeRetentionMs,
            int bloomExpectedInsertions,
            long windowSizeMs,
            long punctuationMs,
            RewardMetrics metrics
    ) {
        return build(
                sourceTopic,
                deltaTopic,
                dltTopic,
                dedupeRetentionMs,
                bloomExpectedInsertions,
                windowSizeMs,
                punctuationMs,
                metrics,
                null
        );
    }

    public static Topology build(
            String sourceTopic,
            String deltaTopic,
            String dltTopic,
            long dedupeRetentionMs,
            int bloomExpectedInsertions,
            long windowSizeMs,
            long punctuationMs,
            RewardMetrics metrics,
            DedupeLedger externalLedger
    ) {
        return build(
                sourceTopic,
                deltaTopic,
                dltTopic,
                dedupeRetentionMs,
                bloomExpectedInsertions,
                DedupeProcessor.DEFAULT_MAX_FUTURE_SKEW_MS,
                DedupeProcessor.DEFAULT_BLOOM_BUCKETS,
                DedupeProcessor.DEFAULT_BLOOM_WARMUP_MAX_KEYS,
                windowSizeMs,
                punctuationMs,
                metrics,
                externalLedger
        );
    }

    public static Topology build(
            String sourceTopic,
            String deltaTopic,
            String dltTopic,
            long dedupeRetentionMs,
            int bloomExpectedInsertions,
            long maxFutureSkewMs,
            int bloomBuckets,
            int bloomWarmupMaxKeys,
            long windowSizeMs,
            long punctuationMs,
            RewardMetrics metrics,
            DedupeLedger externalLedger
    ) {
        return build(
                sourceTopic,
                deltaTopic,
                dltTopic,
                dedupeRetentionMs,
                0L,
                bloomExpectedInsertions,
                maxFutureSkewMs,
                bloomBuckets,
                bloomWarmupMaxKeys,
                windowSizeMs,
                punctuationMs,
                metrics,
                externalLedger
        );
    }

    public static Topology build(
            String sourceTopic,
            String deltaTopic,
            String dltTopic,
            long dedupeRetentionMs,
            long dedupeSegmentIntervalMs,
            int bloomExpectedInsertions,
            long maxFutureSkewMs,
            int bloomBuckets,
            int bloomWarmupMaxKeys,
            long windowSizeMs,
            long punctuationMs,
            RewardMetrics metrics,
            DedupeLedger externalLedger
    ) {
        return build(
                sourceTopic,
                deltaTopic,
                dltTopic,
                dedupeRetentionMs,
                dedupeSegmentIntervalMs,
                bloomExpectedInsertions,
                maxFutureSkewMs,
                bloomBuckets,
                bloomWarmupMaxKeys,
                windowSizeMs,
                punctuationMs,
                metrics,
                externalLedger,
                false,
                false
        );
    }

    public static Topology build(
            String sourceTopic,
            String deltaTopic,
            String dltTopic,
            long dedupeRetentionMs,
            long dedupeSegmentIntervalMs,
            int bloomExpectedInsertions,
            long maxFutureSkewMs,
            int bloomBuckets,
            int bloomWarmupMaxKeys,
            long windowSizeMs,
            long punctuationMs,
            RewardMetrics metrics,
            DedupeLedger externalLedger,
            boolean lifetimeDedupeEnabled,
            boolean repartitionByCompany
    ) {
        RewardMetrics effectiveMetrics = metrics != null ? metrics : RewardMetrics.noop();
        JsonMapper mapper = JsonMapper.builder().build();
        JacksonJsonSerde<InvoiceIssuedEvent> invoiceSerde =
                new JacksonJsonSerde<>(InvoiceIssuedEvent.class, mapper).noTypeInfo();
        JacksonJsonSerde<CompanyRewardDelta> deltaSerde =
                new JacksonJsonSerde<>(CompanyRewardDelta.class, mapper).noTypeInfo();

        long effectiveRetentionMs = Math.max(1_000L, dedupeRetentionMs);
        StoreBuilder<?> windowStore = Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(WindowAggregatorProcessor.STORE),
                Serdes.ByteArray(),
                Serdes.ByteArray()
        ).withCachingEnabled();

        StreamsBuilder builder = new StreamsBuilder();
        String[] dedupeStoreNames;
        if (externalLedger != null) {
            dedupeStoreNames = new String[0];
        } else if (lifetimeDedupeEnabled) {
            StoreBuilder<?> lifetimeStore = Stores.keyValueStoreBuilder(
                    Stores.persistentKeyValueStore(DedupeProcessor.LIFETIME_STORE),
                    Serdes.String(),
                    Serdes.String()
            );
            builder.addStateStore(lifetimeStore);
            dedupeStoreNames = new String[]{DedupeProcessor.LIFETIME_STORE};
        } else {
            StoreBuilder<?> dedupeStore = Stores.windowStoreBuilder(
                    dedupeStoreSupplier(effectiveRetentionMs, dedupeSegmentIntervalMs),
                    Serdes.String(),
                    Serdes.String()
            );
            builder.addStateStore(dedupeStore);
            dedupeStoreNames = new String[]{DedupeProcessor.STORE};
        }
        builder.addStateStore(windowStore);

        KStream<String, InvoiceIssuedEvent> source = builder
                .stream(sourceTopic, Consumed.with(Serdes.String(), invoiceSerde));

        source.split()
                .branch(
                        (key, event) -> !EventValidation.isValidInvoiceEvent(key, event),
                        Branched.withConsumer(invalid -> invalid
                                .peek((key, event) -> effectiveMetrics.recordInvalidEvent())
                                .to(dltTopic, Produced.with(Serdes.String(), invoiceSerde)))
                )
                .defaultBranch(
                        Branched.withConsumer(validEvents -> {
                            KStream<String, InvoiceIssuedEvent> rekeyed = validEvents
                                    .process(
                                            () -> new DedupeProcessor(
                                                    effectiveRetentionMs,
                                                    bloomExpectedInsertions,
                                                    maxFutureSkewMs,
                                                    bloomBuckets,
                                                    bloomWarmupMaxKeys,
                                                    effectiveMetrics,
                                                    externalLedger,
                                                    lifetimeDedupeEnabled
                                            ),
                                            Named.as(DEDUPE_PROCESSOR),
                                            dedupeStoreNames
                                    )
                                    .selectKey((invoiceId, event) -> event.companyId(), Named.as(REKEY_BY_COMPANY));

                            KStream<String, InvoiceIssuedEvent> beforeAggregator = repartitionByCompany
                                    ? rekeyed.repartition(Repartitioned.<String, InvoiceIssuedEvent>as("company-window-repartition")
                                            .withKeySerde(Serdes.String())
                                            .withValueSerde(invoiceSerde))
                                    : rekeyed;

                            beforeAggregator
                                    .process(
                                            () -> new WindowAggregatorProcessor(
                                                    windowSizeMs,
                                                    punctuationMs,
                                                    effectiveMetrics
                                            ),
                                            Named.as(AGGREGATOR_PROCESSOR),
                                            WindowAggregatorProcessor.STORE
                                    )
                                    .to(deltaTopic, Produced.with(Serdes.String(), deltaSerde));
                        })
                );

        Topology topology = builder.build();
        topology.addSink(
                CONFLICT_DLT_SINK,
                dltTopic,
                Serdes.String().serializer(),
                invoiceSerde.serializer(),
                DEDUPE_PROCESSOR
        );
        return topology;
    }

    static WindowBytesStoreSupplier dedupeStoreSupplier(long dedupeRetentionMs, long dedupeSegmentIntervalMs) {
        long effectiveRetentionMs = Math.max(1_000L, dedupeRetentionMs);
        long effectiveSegmentIntervalMs = dedupeSegmentIntervalMs > 0L
                ? Math.max(MIN_SEGMENT_INTERVAL_MS, dedupeSegmentIntervalMs)
                : Math.max(MIN_SEGMENT_INTERVAL_MS, effectiveRetentionMs / 6L);
        return new RocksDbWindowBytesStoreSupplier(
                DedupeProcessor.STORE,
                effectiveRetentionMs,
                effectiveSegmentIntervalMs,
                effectiveRetentionMs,
                false,
                RocksDbWindowBytesStoreSupplier.WindowStoreTypes.DEFAULT_WINDOW_STORE
        );
    }
}
