package com.dropengine.worker.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dropengine")
public record WorkerProperties(
        WorkerConfig worker,
        Topics topics
) {
    public record WorkerConfig(
            String instanceId,
            boolean outboxEnabled,
            long outboxPollIntervalMs,
            int outboxBatchSize,
            int outboxLockTimeoutSeconds,
            int outboxMaxAttempts,
            int simulatedDelayMs,
            boolean demoEnabled
    ) {}

    public record Topics(
            String paymentRequests,
            String paymentRequestsDlq,
            String paymentResults,
            String paymentResultsDlq
    ) {}
}
