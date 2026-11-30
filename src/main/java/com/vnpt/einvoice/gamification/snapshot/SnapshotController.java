package com.vnpt.einvoice.gamification.snapshot;

import com.vnpt.einvoice.gamification.api.ApiErrorResponse;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardReconciliationService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
import java.time.Instant;
import java.util.Locale;
import java.util.Set;

/**
 * Administrative endpoints for Stage 3 disaster recovery: barrier-consistent snapshots and
 * shadow Kafka suffix replay rebuilds, guarded by fail-closed constant-time {@code X-Admin-Token}
 * validation that also rejects weak/placeholder default tokens.
 */
@RestController
@RequestMapping("/api/admin/snapshots")
@ConditionalOnProperty(name = "app.roles.admin-enabled", havingValue = "true", matchIfMissing = true)
public class SnapshotController {

    private static final Logger log = LoggerFactory.getLogger(SnapshotController.class);
    private static final String ADMIN_TOKEN_HEADER = "X-Admin-Token";
    private static final Set<String> PLACEHOLDER_TOKENS = Set.of(
            "changeme",
            "change-me",
            "default",
            "default-token",
            "admin",
            "admin-token",
            "replace-with-vault-managed-admin-token"
    );

    private final LeaderboardSnapshotService snapshotService;
    private final LeaderboardReconciliationService reconciliationService;
    private final byte[] expectedTokenBytes;
    private final boolean requireToken;
    private final boolean placeholderRejected;

    public SnapshotController(LeaderboardSnapshotService snapshotService) {
        this(snapshotService, "", false);
    }

    public SnapshotController(LeaderboardSnapshotService snapshotService, String adminToken) {
        this(snapshotService, adminToken, false);
    }

    public SnapshotController(
            LeaderboardSnapshotService snapshotService,
            String adminToken,
            boolean requireToken
    ) {
        this(snapshotService, null, adminToken, requireToken);
    }

    @Autowired
    public SnapshotController(
            LeaderboardSnapshotService snapshotService,
            @Autowired(required = false) LeaderboardReconciliationService reconciliationService,
            @Value("${app.admin.token:}") String adminToken,
            @Value("${app.admin.require-token:false}") boolean requireToken
    ) {
        this.snapshotService = snapshotService;
        this.reconciliationService = reconciliationService;
        this.requireToken = requireToken;
        String trimmed = adminToken != null ? adminToken.trim() : "";
        boolean isPlaceholder = isUnsafePlaceholder(trimmed);
        this.placeholderRejected = requireToken && isPlaceholder;
        this.expectedTokenBytes = (!trimmed.isEmpty() && !isPlaceholder)
                ? trimmed.getBytes(StandardCharsets.UTF_8)
                : null;
        if (this.requireToken && this.expectedTokenBytes == null) {
            log.warn("app.admin.require-token=true but app.admin.token is blank or placeholder; admin endpoints will fail closed with 401");
        }
    }

    @PostMapping
    ResponseEntity<?> capture(
            @RequestHeader(value = ADMIN_TOKEN_HEADER, required = false) String providedToken
    ) {
        ResponseEntity<ApiErrorResponse> authFailure = checkAuth(providedToken);
        if (authFailure != null) {
            return authFailure;
        }
        return ResponseEntity.ok(snapshotService.captureSnapshot());
    }

    @GetMapping("/latest")
    ResponseEntity<?> latest(
            @RequestHeader(value = ADMIN_TOKEN_HEADER, required = false) String providedToken
    ) {
        ResponseEntity<ApiErrorResponse> authFailure = checkAuth(providedToken);
        if (authFailure != null) {
            return authFailure;
        }
        LeaderboardSnapshot.SnapshotMetadata latest = snapshotService.latestSnapshotMetadata();
        return latest != null ? ResponseEntity.ok(latest) : ResponseEntity.notFound().build();
    }

    @PostMapping("/rebuild")
    ResponseEntity<?> rebuild(
            @RequestHeader(value = ADMIN_TOKEN_HEADER, required = false) String providedToken,
            @RequestParam(required = false) String snapshotId,
            @RequestParam(defaultValue = "false") boolean cold,
            @RequestParam(defaultValue = "false") boolean allowDataGap
    ) {
        ResponseEntity<ApiErrorResponse> authFailure = checkAuth(providedToken);
        if (authFailure != null) {
            return authFailure;
        }
        return ResponseEntity.ok(allowDataGap
                ? snapshotService.rebuild(snapshotId, cold, true)
                : snapshotService.rebuild(snapshotId, cold));
    }

    @PostMapping("/rollback")
    ResponseEntity<?> rollback(
            @RequestHeader(value = ADMIN_TOKEN_HEADER, required = false) String providedToken,
            @RequestParam String generation
    ) {
        ResponseEntity<ApiErrorResponse> authFailure = checkAuth(providedToken);
        if (authFailure != null) {
            return authFailure;
        }
        String active = snapshotService.rollbackGeneration(generation);
        return ResponseEntity.ok(java.util.Map.of("activeGeneration", active));
    }

    @PostMapping("/reconcile")
    ResponseEntity<?> reconcile(
            @RequestHeader(value = ADMIN_TOKEN_HEADER, required = false) String providedToken,
            @RequestParam(defaultValue = "true") boolean repair
    ) {
        ResponseEntity<ApiErrorResponse> authFailure = checkAuth(providedToken);
        if (authFailure != null) {
            return authFailure;
        }
        if (reconciliationService == null) {
            return ResponseEntity.ok(java.util.Map.of("status", "DISABLED"));
        }
        return ResponseEntity.ok(reconciliationService.reconcile(repair));
    }

    private ResponseEntity<ApiErrorResponse> checkAuth(String providedToken) {
        if (expectedTokenBytes == null) {
            if (requireToken || placeholderRejected) {
                return authError(HttpStatus.UNAUTHORIZED, "Admin token is required and must not be blank or placeholder");
            }
            return null;
        }
        if (providedToken == null || providedToken.isBlank()) {
            return authError(HttpStatus.UNAUTHORIZED, "Missing X-Admin-Token header");
        }
        byte[] providedBytes = providedToken.getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(expectedTokenBytes, providedBytes)
                ? null
                : authError(HttpStatus.FORBIDDEN, "Invalid X-Admin-Token header");
    }

    private static boolean isUnsafePlaceholder(String token) {
        if (token.isEmpty()) {
            return false;
        }
        String lower = token.toLowerCase(Locale.ROOT);
        return PLACEHOLDER_TOKENS.contains(lower) || lower.startsWith("replace-with-");
    }

    private static ResponseEntity<ApiErrorResponse> authError(HttpStatus status, String message) {
        return ResponseEntity.status(status).body(new ApiErrorResponse(
                Instant.now(),
                status.value(),
                status.getReasonPhrase(),
                message
        ));
    }
}
