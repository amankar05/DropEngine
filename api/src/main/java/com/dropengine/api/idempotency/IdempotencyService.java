package com.dropengine.api.idempotency;

import com.dropengine.api.common.ApiError;
import com.dropengine.api.common.ApiException;
import com.dropengine.api.common.BadRequestException;
import com.dropengine.api.common.ConflictException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

@Service
public class IdempotencyService {

    private final NamedParameterJdbcTemplate jdbc;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate txTemplate;

    public IdempotencyService(
            NamedParameterJdbcTemplate jdbc,
            ObjectMapper objectMapper,
            PlatformTransactionManager txManager
    ) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
        this.txTemplate = new TransactionTemplate(txManager);
    }

    public <T> ExecutionResult<T> execute(
            UUID buyerId,
            String operation,
            String idempotencyKey,
            String requestHash,
            Class<T> responseType,
            Supplier<Outcome<T>> businessAction
    ) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new BadRequestException("MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required");
        }
        String trimmedKey = idempotencyKey.trim();
        if (trimmedKey.length() > 160) {
            throw new BadRequestException("INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be at most 160 characters");
        }

        return txTemplate.execute(status -> {
            UUID recordId = UUID.randomUUID();
            List<UUID> inserted = jdbc.query("""
                    INSERT INTO idempotency_records (
                        id, buyer_id, operation, idempotency_key, request_hash, status, created_at, updated_at
                    ) VALUES (
                        :id, :buyerId, :operation, :key, :requestHash, 'IN_PROGRESS', clock_timestamp(), clock_timestamp()
                    )
                    ON CONFLICT (buyer_id, operation, idempotency_key) DO NOTHING
                    RETURNING id
                    """,
                    new MapSqlParameterSource()
                            .addValue("id", recordId)
                            .addValue("buyerId", buyerId)
                            .addValue("operation", operation)
                            .addValue("key", trimmedKey)
                            .addValue("requestHash", requestHash),
                    (rs, rowNum) -> UUID.fromString(rs.getString("id"))
            );

            if (inserted.isEmpty()) {
                StoredRecord existing = jdbc.queryForObject("""
                        SELECT request_hash, status, response_status, response_body
                        FROM idempotency_records
                        WHERE buyer_id = :buyerId
                          AND operation = :operation
                          AND idempotency_key = :key
                        """,
                        new MapSqlParameterSource()
                                .addValue("buyerId", buyerId)
                                .addValue("operation", operation)
                                .addValue("key", trimmedKey),
                        (rs, rowNum) -> new StoredRecord(
                                rs.getString("request_hash"),
                                rs.getString("status"),
                                (Integer) rs.getObject("response_status"),
                                rs.getString("response_body")
                        )
                );

                if (!requestHash.equals(existing.requestHash())) {
                    throw new ConflictException(
                            "IDEMPOTENCY_KEY_CONFLICT",
                            "Idempotency-Key was already used with a different request payload"
                    );
                }
                if (!"COMPLETED".equals(existing.status()) || existing.responseStatus() == null) {
                    throw new ConflictException(
                            "IDEMPOTENCY_IN_PROGRESS",
                            "A request with this Idempotency-Key is currently in progress"
                    );
                }

                return new ExecutionResult<>(
                        existing.responseStatus(),
                        existing.responseBody(),
                        deserializeIfSuccess(existing.responseStatus(), existing.responseBody(), responseType),
                        true
                );
            }

            int responseStatus;
            String responseBody;
            T typedBody = null;
            try {
                Outcome<T> outcome = businessAction.get();
                responseStatus = outcome.status().value();
                typedBody = outcome.body();
                responseBody = serialize(outcome.body());
            } catch (ApiException apiEx) {
                responseStatus = apiEx.getStatus().value();
                responseBody = serialize(ApiError.of(apiEx));
            }

            jdbc.update("""
                    UPDATE idempotency_records
                    SET status = 'COMPLETED',
                        response_status = :responseStatus,
                        response_body = :responseBody,
                        updated_at = clock_timestamp()
                    WHERE id = :id
                    """,
                    new MapSqlParameterSource()
                            .addValue("id", recordId)
                            .addValue("responseStatus", responseStatus)
                            .addValue("responseBody", responseBody)
            );

            return new ExecutionResult<>(responseStatus, responseBody, typedBody, false);
        });
    }

    private <T> T deserializeIfSuccess(int statusCode, String json, Class<T> type) {
        if (statusCode < 200 || statusCode >= 300 || json == null) {
            return null;
        }
        try {
            return objectMapper.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to deserialize stored idempotent response", e);
        }
    }

    private String serialize(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize idempotent response", e);
        }
    }

    public record Outcome<T>(HttpStatus status, T body) {}

    public record ExecutionResult<T>(
            int httpStatus,
            String rawJson,
            T typedBody,
            boolean replayed
    ) {
        public ResponseEntity<String> toResponseEntity() {
            return ResponseEntity.status(httpStatus)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(rawJson);
        }
    }

    private record StoredRecord(
            String requestHash,
            String status,
            Integer responseStatus,
            String responseBody
    ) {}
}
