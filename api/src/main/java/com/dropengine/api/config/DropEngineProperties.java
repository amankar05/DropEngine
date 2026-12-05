package com.dropengine.api.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dropengine")
public record DropEngineProperties(
        String replicaId,
        int holdDurationSeconds,
        Cleanup cleanup,
        Outbox outbox,
        Topics topics,
        Worker worker,
        Demo demo
) {
    public record Cleanup(boolean enabled, long intervalMs) {}

    public record Outbox(boolean enabled, long pollIntervalMs, int batchSize, int lockTimeoutSeconds, int maxAttempts) {}

    public record Topics(String paymentRequests, String paymentResults, String paymentResultsDlq) {}

    public record Worker(String baseUrl) {}

    public record Demo(boolean enabled, String targetBaseUrl, int maxBuyers, int maxConcurrency) {}
}
