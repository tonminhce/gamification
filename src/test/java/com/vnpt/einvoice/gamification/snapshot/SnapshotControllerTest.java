package com.vnpt.einvoice.gamification.snapshot;

import com.vnpt.einvoice.gamification.exception.ApiExceptionHandler;
import com.vnpt.einvoice.gamification.exception.ConflictException;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Instant;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class SnapshotControllerTest {

    @Test
    void failClosedWhenRequireTokenEnabledAndConfiguredTokenBlank() throws Exception {
        LeaderboardSnapshotService snapshotService = mock(LeaderboardSnapshotService.class);
        SnapshotController controller = new SnapshotController(snapshotService, "   ", true);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new ApiExceptionHandler())
                .build();

        mvc.perform(post("/api/admin/snapshots"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));
        mvc.perform(get("/api/admin/snapshots/latest").header("X-Admin-Token", "anything"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));
        mvc.perform(post("/api/admin/snapshots/rebuild").param("cold", "true"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));

        verify(snapshotService, never()).captureSnapshot();
        verify(snapshotService, never()).latestSnapshotMetadata();
        verify(snapshotService, never()).rebuild(any(), anyBoolean());
    }

    @Test
    void rejectsPlaceholderAdminTokensEvenWhenProvidedInHeader() throws Exception {
        LeaderboardSnapshotService snapshotService = mock(LeaderboardSnapshotService.class);
        for (String placeholder : new String[]{
                "replace-with-vault-managed-admin-token",
                "changeme",
                "admin-token"
        }) {
            SnapshotController controller = new SnapshotController(snapshotService, placeholder, true);
            MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                    .setControllerAdvice(new ApiExceptionHandler())
                    .build();

            mvc.perform(post("/api/admin/snapshots").header("X-Admin-Token", placeholder))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.status").value(401));
        }
        verify(snapshotService, never()).captureSnapshot();
    }

    @Test
    void enforcesTokenWhenConfiguredAndAllowsDevModeWhenNotRequired() throws Exception {
        LeaderboardSnapshotService snapshotService = mock(LeaderboardSnapshotService.class);
        LeaderboardSnapshot.SnapshotMetadata meta = new LeaderboardSnapshot.SnapshotMetadata(
                "snap-1", Instant.now(), "company-reward-deltas", 4, Map.of(0, 1L), 1, 10L);
        when(snapshotService.captureSnapshot()).thenReturn(meta);

        // require-token=true with valid token
        MockMvc strictMvc = MockMvcBuilders.standaloneSetup(new SnapshotController(snapshotService, "secret-123", true))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();
        strictMvc.perform(post("/api/admin/snapshots"))
                .andExpect(status().isUnauthorized());
        strictMvc.perform(post("/api/admin/snapshots").header("X-Admin-Token", "wrong"))
                .andExpect(status().isForbidden());
        strictMvc.perform(post("/api/admin/snapshots").header("X-Admin-Token", "secret-123"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.snapshotId").value("snap-1"));

        // require-token=false with blank token permits dev calls
        MockMvc devMvc = MockMvcBuilders.standaloneSetup(new SnapshotController(snapshotService, "", false))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();
        devMvc.perform(post("/api/admin/snapshots"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.snapshotId").value("snap-1"));

        when(snapshotService.rebuild(null, true))
                .thenThrow(new ConflictException("Concurrent rebuild already in progress"));
        devMvc.perform(post("/api/admin/snapshots/rebuild").param("cold", "true"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.status").value(409));
    }
}
