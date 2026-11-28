package com.vnpt.einvoice.gamification.snapshot;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * Administrative endpoints for Stage 3 disaster recovery: barrier-consistent snapshots and
 * Kafka suffix replay rebuilds, guarded by optional constant-time {@code X-Admin-Token} validation.
 */
@RestController
@RequestMapping("/api/admin/snapshots")
@ConditionalOnProperty(name = "app.roles.admin-enabled", havingValue = "true", matchIfMissing = true)
public class SnapshotController {

    private static final String ADMIN_TOKEN_HEADER = "X-Admin-Token";

    private final LeaderboardSnapshotService snapshotService;
    private final byte[] expectedTokenBytes;

    public SnapshotController(LeaderboardSnapshotService snapshotService) {
        this(snapshotService, "");
    }

    @Autowired
    public SnapshotController(
            LeaderboardSnapshotService snapshotService,
            @Value("${app.admin.token:}") String adminToken
    ) {
        this.snapshotService = snapshotService;
        this.expectedTokenBytes = (adminToken != null && !adminToken.isBlank())
                ? adminToken.getBytes(StandardCharsets.UTF_8)
                : null;
    }

    @PostMapping
    ResponseEntity<LeaderboardSnapshot.SnapshotMetadata> capture(
            @RequestHeader(value = ADMIN_TOKEN_HEADER, required = false) String providedToken
    ) {
        HttpStatus authFailure = checkAuth(providedToken);
        if (authFailure != null) {
            return ResponseEntity.status(authFailure).build();
        }
        return ResponseEntity.ok(snapshotService.captureSnapshot());
    }

    @GetMapping("/latest")
    ResponseEntity<LeaderboardSnapshot.SnapshotMetadata> latest(
            @RequestHeader(value = ADMIN_TOKEN_HEADER, required = false) String providedToken
    ) {
        HttpStatus authFailure = checkAuth(providedToken);
        if (authFailure != null) {
            return ResponseEntity.status(authFailure).build();
        }
        LeaderboardSnapshot.SnapshotMetadata latest = snapshotService.latestSnapshotMetadata();
        return latest != null ? ResponseEntity.ok(latest) : ResponseEntity.notFound().build();
    }

    @PostMapping("/rebuild")
    ResponseEntity<LeaderboardSnapshot.RebuildReport> rebuild(
            @RequestHeader(value = ADMIN_TOKEN_HEADER, required = false) String providedToken,
            @RequestParam(required = false) String snapshotId,
            @RequestParam(defaultValue = "false") boolean cold
    ) {
        HttpStatus authFailure = checkAuth(providedToken);
        if (authFailure != null) {
            return ResponseEntity.status(authFailure).build();
        }
        return ResponseEntity.ok(snapshotService.rebuild(snapshotId, cold));
    }

    private HttpStatus checkAuth(String providedToken) {
        if (expectedTokenBytes == null) {
            return null;
        }
        if (providedToken == null || providedToken.isBlank()) {
            return HttpStatus.UNAUTHORIZED;
        }
        byte[] providedBytes = providedToken.getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(expectedTokenBytes, providedBytes) ? null : HttpStatus.FORBIDDEN;
    }
}
