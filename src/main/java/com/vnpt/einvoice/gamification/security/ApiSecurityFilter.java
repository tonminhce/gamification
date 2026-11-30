package com.vnpt.einvoice.gamification.security;

import com.vnpt.einvoice.gamification.api.ApiErrorResponse;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.json.JsonMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Production security enforcement filter providing:
 * <ul>
 *     <li>Fail-closed constant-time service token ({@code X-Service-Token} / {@code Authorization: Bearer}) authentication</li>
 *     <li>Per-tenant token authentication and cross-tenant authorization on {@code /api/companies/{companyId}/**}</li>
 *     <li>Optional HMAC-SHA256 signature verification ({@code X-Service-Signature} + {@code X-Service-Timestamp})</li>
 *     <li>Lock-free per-caller 1-second rate limiting ({@code 429 Too Many Requests})</li>
 * </ul>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
@EnableConfigurationProperties(ApiSecurityProperties.class)
@ConditionalOnProperty(name = "app.security.enabled", havingValue = "true")
public class ApiSecurityFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(ApiSecurityFilter.class);
    public static final String CALLER_TENANT_ATTR = "gamification.caller.tenant";
    public static final String SERVICE_TOKEN_HEADER = "X-Service-Token";
    public static final String TENANT_ID_HEADER = "X-Tenant-Id";
    public static final String SIGNATURE_HEADER = "X-Service-Signature";
    public static final String TIMESTAMP_HEADER = "X-Service-Timestamp";

    private final ApiSecurityProperties properties;
    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private final Map<String, RateWindow> rateLimiters = new ConcurrentHashMap<>();

    public ApiSecurityFilter(ApiSecurityProperties properties) {
        this.properties = properties;
        if (isBlank(properties.getServiceToken()) && properties.getTenantTokens().isEmpty()) {
            log.warn("app.security.enabled=true with no serviceToken or tenantTokens configured; API routes will fail closed with 401");
        }
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String path = request.getRequestURI();
        if (isPublicProbe(path)) {
            filterChain.doFilter(request, response);
            return;
        }
        // Admin snapshot endpoints enforce dedicated X-Admin-Token authentication in SnapshotController.
        if (path.startsWith("/api/admin/")) {
            filterChain.doFilter(request, response);
            return;
        }
        if (path.startsWith("/actuator/") && !properties.isProtectActuator()) {
            filterChain.doFilter(request, response);
            return;
        }

        String token = extractToken(request);
        if (isBlank(token)) {
            writeError(response, HttpStatus.UNAUTHORIZED, "Missing authentication credentials");
            return;
        }

        String principalTenant = resolveAuthorizedTenant(token);
        if (principalTenant == null) {
            writeError(response, HttpStatus.FORBIDDEN, "Invalid authentication token");
            return;
        }

        if (!"*".equals(principalTenant)) {
            String headerTenant = request.getHeader(TENANT_ID_HEADER);
            if (!isBlank(headerTenant) && !principalTenant.equals(headerTenant.trim())) {
                writeError(response, HttpStatus.FORBIDDEN, "Tenant header mismatch");
                return;
            }
        } else {
            String headerTenant = request.getHeader(TENANT_ID_HEADER);
            if (!isBlank(headerTenant)) {
                request.setAttribute(CALLER_TENANT_ATTR, headerTenant.trim());
            } else {
                request.setAttribute(CALLER_TENANT_ATTR, "*");
            }
        }

        if (!"*".equals(principalTenant)) {
            request.setAttribute(CALLER_TENANT_ATTR, principalTenant);
        }

        if (properties.isRequireHmacOnIngress() && path.startsWith("/api/invoices/")) {
            if (!verifyHmacHeader(request)) {
                writeError(response, HttpStatus.UNAUTHORIZED, "Missing or invalid HMAC signature");
                return;
            }
        }

        if (path.startsWith("/api/companies/")) {
            String targetCompanyId = extractCompanyIdFromPath(path);
            String effectiveTenant = (String) request.getAttribute(CALLER_TENANT_ATTR);
            if (targetCompanyId != null && effectiveTenant != null && !"*".equals(effectiveTenant)
                    && !effectiveTenant.equals(targetCompanyId)) {
                writeError(response, HttpStatus.FORBIDDEN,
                        "Caller is not authorized to access companyId=" + targetCompanyId);
                return;
            }
        }

        if (path.startsWith("/api/leaderboard/") && !"*".equals(principalTenant)) {
            writeError(response, HttpStatus.FORBIDDEN,
                    "Global leaderboard access requires service-level privileges");
            return;
        }

        String rateKey = ("*".equals(principalTenant) ? "service:" : "tenant:" + principalTenant + ":")
                + request.getRemoteAddr();
        if (!allowRateLimit(rateKey)) {
            response.setHeader("Retry-After", "1");
            writeError(response, HttpStatus.TOO_MANY_REQUESTS, "Rate limit exceeded; retry shortly");
            return;
        }

        filterChain.doFilter(request, response);
    }

    private String resolveAuthorizedTenant(String providedToken) {
        byte[] providedBytes = providedToken.getBytes(StandardCharsets.UTF_8);
        String serviceToken = properties.getServiceToken();
        if (!isBlank(serviceToken)) {
            byte[] expected = serviceToken.trim().getBytes(StandardCharsets.UTF_8);
            if (MessageDigest.isEqual(expected, providedBytes)) {
                return "*";
            }
        }
        for (Map.Entry<String, String> entry : properties.getTenantTokens().entrySet()) {
            String tenantToken = entry.getValue();
            if (isBlank(tenantToken)) {
                continue;
            }
            if (MessageDigest.isEqual(tenantToken.trim().getBytes(StandardCharsets.UTF_8), providedBytes)) {
                return entry.getKey();
            }
        }
        return null;
    }

    private boolean verifyHmacHeader(HttpServletRequest request) {
        String secret = properties.getHmacSecret();
        if (isBlank(secret)) {
            return false;
        }
        String signature = request.getHeader(SIGNATURE_HEADER);
        String tsRaw = request.getHeader(TIMESTAMP_HEADER);
        if (isBlank(signature) || isBlank(tsRaw)) {
            return false;
        }
        long timestampSec;
        try {
            timestampSec = Long.parseLong(tsRaw.trim());
        } catch (NumberFormatException ex) {
            return false;
        }
        long nowSec = Instant.now().getEpochSecond();
        if (Math.abs(nowSec - timestampSec) > properties.getMaxTimestampSkewSeconds()) {
            return false;
        }
        String canonical = request.getMethod() + ":" + request.getRequestURI() + ":" + tsRaw.trim();
        String expectedHex = computeHmacSha256Hex(secret, canonical);
        return MessageDigest.isEqual(
                expectedHex.getBytes(StandardCharsets.US_ASCII),
                signature.trim().toLowerCase().getBytes(StandardCharsets.US_ASCII)
        );
    }

    public static String computeHmacSha256Hex(String secret, String message) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] digest = mac.doFinal(message.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to compute HMAC-SHA256", ex);
        }
    }

    private boolean allowRateLimit(String key) {
        long currentSecond = System.currentTimeMillis() / 1_000L;
        RateWindow window = rateLimiters.computeIfAbsent(key, ignored -> new RateWindow(currentSecond));
        return window.tryAcquire(currentSecond, properties.getRateLimitPerSecond());
    }

    private static boolean isPublicProbe(String path) {
        return "/actuator/health".equals(path)
                || path.startsWith("/actuator/health/");
    }

    private static String extractToken(HttpServletRequest request) {
        String serviceHeader = request.getHeader(SERVICE_TOKEN_HEADER);
        if (!isBlank(serviceHeader)) {
            return serviceHeader.trim();
        }
        String authHeader = request.getHeader("Authorization");
        if (authHeader != null && authHeader.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return authHeader.substring(7).trim();
        }
        return null;
    }

    private static String extractCompanyIdFromPath(String path) {
        String prefix = "/api/companies/";
        if (!path.startsWith(prefix)) {
            return null;
        }
        String remainder = path.substring(prefix.length());
        int slash = remainder.indexOf('/');
        String candidate = slash >= 0 ? remainder.substring(0, slash) : remainder;
        return candidate.isBlank() ? null : candidate;
    }

    private void writeError(HttpServletResponse response, HttpStatus status, String message) throws IOException {
        response.setStatus(status.value());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        ApiErrorResponse payload = new ApiErrorResponse(
                Instant.now(),
                status.value(),
                status.getReasonPhrase(),
                message
        );
        response.getWriter().write(jsonMapper.writeValueAsString(payload));
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private static final class RateWindow {
        private final AtomicLong second = new AtomicLong();
        private final AtomicInteger count = new AtomicInteger();

        RateWindow(long initialSecond) {
            this.second.set(initialSecond);
        }

        boolean tryAcquire(long nowSecond, int maxPerSecond) {
            long prev = second.get();
            if (prev != nowSecond && second.compareAndSet(prev, nowSecond)) {
                count.set(0);
            }
            return count.incrementAndGet() <= maxPerSecond;
        }
    }
}
