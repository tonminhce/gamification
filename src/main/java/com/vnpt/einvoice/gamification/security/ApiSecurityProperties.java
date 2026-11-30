package com.vnpt.einvoice.gamification.security;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Configuration properties for production API authentication, tenant isolation,
 * optional HMAC request signing, and per-caller rate limiting.
 */
@ConfigurationProperties(prefix = "app.security")
public class ApiSecurityProperties {

    private boolean enabled = false;
    private String serviceToken = "";
    private String hmacSecret = "";
    private boolean requireHmacOnIngress = false;
    private long maxTimestampSkewSeconds = 300L;
    private boolean protectActuator = false;
    private int rateLimitPerSecond = 5_000;
    private Map<String, String> tenantTokens = new LinkedHashMap<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getServiceToken() {
        return serviceToken;
    }

    public void setServiceToken(String serviceToken) {
        this.serviceToken = serviceToken != null ? serviceToken : "";
    }

    public String getHmacSecret() {
        return hmacSecret;
    }

    public void setHmacSecret(String hmacSecret) {
        this.hmacSecret = hmacSecret != null ? hmacSecret : "";
    }

    public boolean isRequireHmacOnIngress() {
        return requireHmacOnIngress;
    }

    public void setRequireHmacOnIngress(boolean requireHmacOnIngress) {
        this.requireHmacOnIngress = requireHmacOnIngress;
    }

    public long getMaxTimestampSkewSeconds() {
        return maxTimestampSkewSeconds;
    }

    public void setMaxTimestampSkewSeconds(long maxTimestampSkewSeconds) {
        this.maxTimestampSkewSeconds = Math.max(5L, maxTimestampSkewSeconds);
    }

    public boolean isProtectActuator() {
        return protectActuator;
    }

    public void setProtectActuator(boolean protectActuator) {
        this.protectActuator = protectActuator;
    }

    public int getRateLimitPerSecond() {
        return rateLimitPerSecond;
    }

    public void setRateLimitPerSecond(int rateLimitPerSecond) {
        this.rateLimitPerSecond = Math.max(1, rateLimitPerSecond);
    }

    public Map<String, String> getTenantTokens() {
        return tenantTokens;
    }

    public void setTenantTokens(Map<String, String> tenantTokens) {
        this.tenantTokens = tenantTokens != null ? tenantTokens : new LinkedHashMap<>();
    }
}
