package com.dropengine.worker.config;

import com.dropengine.worker.payment.WorkerPaymentEvents;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.UUID;

@Configuration
public class KafkaWorkerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaWorkerConfig.class);

    @Bean
    public NewTopic workerPaymentRequestsTopic(WorkerProperties properties) {
        return TopicBuilder.name(properties.topics().paymentRequests())
                .partitions(4)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic workerPaymentRequestsDlqTopic(WorkerProperties properties) {
        return TopicBuilder.name(properties.topics().paymentRequestsDlq())
                .partitions(2)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic workerPaymentResultsTopic(WorkerProperties properties) {
        return TopicBuilder.name(properties.topics().paymentResults())
                .partitions(4)
                .replicas(1)
                .build();
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> workerKafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            KafkaTemplate<String, String> kafkaTemplate,
            NamedParameterJdbcTemplate jdbc,
            ObjectMapper objectMapper,
            WorkerProperties properties
    ) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        DeadLetterPublishingRecoverer dlqRecoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new TopicPartition(properties.topics().paymentRequestsDlq(), 0)
        );

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, ex) -> {
                    persistFailedEvent(jdbc, objectMapper, record, ex);
                    dlqRecoverer.accept(record, ex);
                },
                new FixedBackOff(300L, 3L)
        );
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    private void persistFailedEvent(
            NamedParameterJdbcTemplate jdbc,
            ObjectMapper objectMapper,
            ConsumerRecord<?, ?> record,
            Exception ex
    ) {
        try {
            String payload = record.value() == null ? "" : String.valueOf(record.value());
            String key = record.key() == null ? null : String.valueOf(record.key());
            UUID eventId = null;
            UUID attemptId = null;
            try {
                WorkerPaymentEvents.PaymentRequestedEvent parsed =
                        objectMapper.readValue(payload, WorkerPaymentEvents.PaymentRequestedEvent.class);
                eventId = parsed.eventId();
                attemptId = parsed.checkoutAttemptId();
            } catch (Exception ignored) {
                // malformed JSON payload still gets captured in failed_events
            }
            jdbc.update("""
                    INSERT INTO worker.failed_events (
                        id, event_id, checkout_attempt_id, topic, partition_key, event_type,
                        payload, attempts, error_message, status, first_failed_at, last_failed_at
                    ) VALUES (
                        :id, :eventId, :attemptId, :topic, :partitionKey, 'PaymentRequested',
                        :payload, 4, :errorMessage, 'DEAD_LETTER', clock_timestamp(), clock_timestamp()
                    )
                    """,
                    new MapSqlParameterSource()
                            .addValue("id", UUID.randomUUID())
                            .addValue("eventId", eventId)
                            .addValue("attemptId", attemptId)
                            .addValue("topic", record.topic())
                            .addValue("partitionKey", key)
                            .addValue("payload", payload)
                            .addValue("errorMessage", ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage())
            );
        } catch (Exception dbEx) {
            log.error("Failed to record worker dead-letter event: {}", dbEx.getMessage());
        }
    }
}
