package com.vnpt.einvoice.gamification.config;

import com.vnpt.einvoice.gamification.invoice.InvoiceController;
import com.vnpt.einvoice.gamification.invoice.InvoiceEventPublisher;
import com.vnpt.einvoice.gamification.leaderboard.CompanyController;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardApplyService;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardController;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardProjector;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardService;
import com.vnpt.einvoice.gamification.snapshot.LeaderboardSnapshotService;
import com.vnpt.einvoice.gamification.snapshot.SnapshotController;
import org.apache.kafka.streams.KafkaStreams;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RewardStreamsConfigTest {

    @Test
    void livenessDifferentiatesRebalancingUpFromErrorAndNotRunningDown() {
        RewardStreamsConfig config = new RewardStreamsConfig();
        KafkaStreams streams = mock(KafkaStreams.class);
        var liveness = config.kafkaStreamsLivenessHealthIndicator(streams);
        var readiness = config.kafkaStreamsHealthIndicator(streams);

        when(streams.state()).thenReturn(KafkaStreams.State.REBALANCING);
        assertEquals(Status.UP, liveness.health().getStatus());
        assertEquals(Status.UP, readiness.health().getStatus());

        when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);
        assertEquals(Status.UP, liveness.health().getStatus());
        assertEquals(Status.UP, readiness.health().getStatus());

        when(streams.state()).thenReturn(KafkaStreams.State.ERROR);
        assertEquals(Status.DOWN, liveness.health().getStatus());
        assertEquals(Status.DOWN, readiness.health().getStatus());

        when(streams.state()).thenReturn(KafkaStreams.State.PENDING_ERROR);
        assertEquals(Status.DOWN, liveness.health().getStatus());
        assertEquals(Status.DOWN, readiness.health().getStatus());

        when(streams.state()).thenReturn(KafkaStreams.State.NOT_RUNNING);
        assertEquals(Status.DOWN, liveness.health().getStatus());
        assertEquals(Status.DOWN, readiness.health().getStatus());
    }

    @Test
    void roleFeatureFlagsDisableDedicatedComponentBeans() {
        new ApplicationContextRunner()
                .withUserConfiguration(
                        InvoiceController.class,
                        InvoiceEventPublisher.class,
                        LeaderboardController.class,
                        CompanyController.class,
                        LeaderboardProjector.class,
                        SnapshotController.class,
                        LeaderboardSnapshotService.class
                )
                .withBean(LeaderboardService.class, () -> mock(LeaderboardService.class))
                .withBean(LeaderboardApplyService.class, () -> mock(LeaderboardApplyService.class))
                .withPropertyValues(
                        "app.roles.ingress-enabled=false",
                        "app.roles.read-api-enabled=false",
                        "app.roles.projector-enabled=false",
                        "app.roles.admin-enabled=false"
                )
                .run(ctx -> {
                    assertFalse(ctx.containsBean("invoiceController"));
                    assertFalse(ctx.containsBean("invoiceEventPublisher"));
                    assertFalse(ctx.containsBean("leaderboardController"));
                    assertFalse(ctx.containsBean("companyController"));
                    assertFalse(ctx.containsBean("leaderboardProjector"));
                    assertFalse(ctx.containsBean("snapshotController"));
                    assertFalse(ctx.containsBean("leaderboardSnapshotService"));
                });
    }

    @Test
    void partitionGuardFailsClosedWhenTopicPartitionCountChangesWithExistingRocksDbState(@TempDir Path tempDir) throws Exception {
        Path appStateDir = tempDir.resolve("einvoice-reward-streams");
        Files.createDirectories(appStateDir.resolve("0_0"));
        RewardStreamsConfig.verifyOrRecordPartitionManifest(appStateDir, "invoice-events", 12, false);

        // Same partition count succeeds
        RewardStreamsConfig.verifyOrRecordPartitionManifest(appStateDir, "invoice-events", 12, false);

        // Rescaling 12 -> 64 with existing RocksDB state fails closed unless allowPartitionChange=true
        IllegalStateException ex = assertThrows(
                IllegalStateException.class,
                () -> RewardStreamsConfig.verifyOrRecordPartitionManifest(appStateDir, "invoice-events", 64, false)
        );
        assertTrue(ex.getMessage().contains("from 12 to 64"));

        // Explicit allowPartitionChange=true permits migration after drain/re-shard
        RewardStreamsConfig.verifyOrRecordPartitionManifest(appStateDir, "invoice-events", 64, true);
    }
}
