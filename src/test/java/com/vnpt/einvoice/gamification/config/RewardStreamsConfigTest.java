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
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
}
