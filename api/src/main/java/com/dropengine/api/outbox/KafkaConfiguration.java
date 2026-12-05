package com.dropengine.api.outbox;

import com.dropengine.api.config.DropEngineProperties;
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
public class KafkaConfiguration {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfiguration.class);

    @Bean
    public NewTopic paymentRequestsTopic(DropEngineProperties properties) {
        return TopicBuilder.name(properties.topics().paymentRequests())
                .partitions(4)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic paymentResultsTopic(DropEngineProperties properties) {
        return TopicBuilder.name(properties.topics().paymentResults())
                .partitions(4)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic paymentResultsDlqTopic(DropEngineProperties properties) {
        return TopicBuilder.name(properties.topics().paymentResultsDlq())
                .partitions(2)
                .replicas(1)
                .build();
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            KafkaTemplate<String, String> kafkaTemplate,
            NamedParameterJdbcTemplate jdbc,
            DropEngineProperties properties
    ) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        DeadLetterPublishingRecoverer dlqRecoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new TopicPartition(properties.topics().paymentResultsDlq(), 0)
        );

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, ex) -> {
                    recordFailedEvent(jdbc, record, ex);
                    dlqRecoverer.accept(record, ex);
                },
                new FixedBackOff(500L, 3L)
        );
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    private void recordFailedEvent(
            NamedParameterJdbcTemplate jdbc,
            ConsumerRecord<?, ?> record,
            Exception ex
    ) {
        try {
            String payload = record.value() == null ? "" : String.valueOf(record.value());
            String key = record.key() == null ? null : String.valueOf(record.key());
            jdbc.update("""
                    INSERT INTO failed_events (
                        id, event_id, topic, partition_key, event_type, payload,
                        attempts, error_message, status, first_failed_at, last_failed_at
                    ) VALUES (
                        :id, NULL, :topic, :partitionKey, 'PaymentResult', :payload,
                        4, :errorMessage, 'DEAD_LETTER', clock_timestamp(), clock_timestamp()
                    )
                    """,
                    new MapSqlParameterSource()
                            .addValue("id", UUID.randomUUID())
                            .addValue("topic", record.topic())
                            .addValue("partitionKey", key)
                            .addValue("payload", payload)
                            .addValue("errorMessage", ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage())
            );
        } catch (Exception dbEx) {
            log.error("Failed to persist dead-letter event record: {}", dbEx.getMessage());
        }
    }
}
