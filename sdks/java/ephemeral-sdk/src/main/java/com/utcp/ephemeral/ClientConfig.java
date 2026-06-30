package com.utcp.ephemeral;

import java.time.Duration;

/**
 * Configuration for EphemeralClient connection.
 */
public class ClientConfig {
    private final String endpoint;
    private final String sessionId;
    private final String tenantId;
    private final String jwtToken;
    private final String apiKey;
    private final String toolPrefix;
    private final Duration heartbeatInterval;
    private final Duration reconnectDelay;
    private final int maxReconnectAttempts;
    private final boolean useTls;

    private ClientConfig(Builder builder) {
        this.endpoint = builder.endpoint;
        this.sessionId = builder.sessionId;
        this.tenantId = builder.tenantId;
        this.jwtToken = builder.jwtToken;
        this.apiKey = builder.apiKey;
        this.toolPrefix = builder.toolPrefix;
        this.heartbeatInterval = builder.heartbeatInterval;
        this.reconnectDelay = builder.reconnectDelay;
        this.maxReconnectAttempts = builder.maxReconnectAttempts;
        this.useTls = builder.useTls;
    }

    public static Builder builder(String endpoint) {
        return new Builder(endpoint);
    }

    public static class Builder {
        private final String endpoint;
        private String sessionId = null;
        private String tenantId = null;
        private String jwtToken = null;
        private String apiKey = null;
        private String toolPrefix = "local";
        private Duration heartbeatInterval = Duration.ofSeconds(30);
        private Duration reconnectDelay = Duration.ofSeconds(5);
        private int maxReconnectAttempts = 5;
        private boolean useTls = false;

        public Builder(String endpoint) {
            this.endpoint = endpoint;
        }

        /**
         * Set session ID for session-scoped tools (temporary, cleaned on disconnect).
         */
        public Builder sessionId(String sessionId) {
            this.sessionId = sessionId;
            return this;
        }

        /**
         * Set tenant ID for tenant-scoped tools (persistent across reconnects).
         */
        public Builder tenantId(String tenantId) {
            this.tenantId = tenantId;
            return this;
        }

        /**
         * Set JWT token for authentication (session-based auth).
         */
        public Builder jwtToken(String jwtToken) {
            this.jwtToken = jwtToken;
            return this;
        }

        /**
         * Set API key for authentication (tenant-based auth).
         */
        public Builder apiKey(String apiKey) {
            this.apiKey = apiKey;
            return this;
        }

        /**
         * Set tool name prefix (default: "local").
         * Tools will be registered as "ephemeral.{prefix}.{name}".
         */
        public Builder toolPrefix(String toolPrefix) {
            this.toolPrefix = toolPrefix;
            return this;
        }

        /**
         * Set heartbeat interval (default: 30s).
         */
        public Builder heartbeatInterval(Duration heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
            return this;
        }

        /**
         * Set reconnect delay (default: 5s).
         */
        public Builder reconnectDelay(Duration reconnectDelay) {
            this.reconnectDelay = reconnectDelay;
            return this;
        }

        /**
         * Set max reconnect attempts (default: 5).
         */
        public Builder maxReconnectAttempts(int maxReconnectAttempts) {
            this.maxReconnectAttempts = maxReconnectAttempts;
            return this;
        }

        /**
         * Enable TLS for gRPC connection (default: false).
         */
        public Builder useTls(boolean useTls) {
            this.useTls = useTls;
            return this;
        }

        public ClientConfig build() {
            if (jwtToken == null && apiKey == null) {
                throw new IllegalStateException("Either jwtToken or apiKey must be provided");
            }
            if (sessionId == null && tenantId == null) {
                throw new IllegalStateException("Either sessionId or tenantId must be provided");
            }
            return new ClientConfig(this);
        }
    }

    // Getters
    public String getEndpoint() { return endpoint; }
    public String getSessionId() { return sessionId; }
    public String getTenantId() { return tenantId; }
    public String getJwtToken() { return jwtToken; }
    public String getApiKey() { return apiKey; }
    public String getToolPrefix() { return toolPrefix; }
    public Duration getHeartbeatInterval() { return heartbeatInterval; }
    public Duration getReconnectDelay() { return reconnectDelay; }
    public int getMaxReconnectAttempts() { return maxReconnectAttempts; }
    public boolean isUseTls() { return useTls; }
}
