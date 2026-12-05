package com.dropengine.api.session;

import com.dropengine.api.common.HashUtils;
import com.dropengine.api.common.UnauthorizedException;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;

import java.security.SecureRandom;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

@Service
public class BuyerSessionService {

    public static final String SESSION_HEADER = "X-Buyer-Session";

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    private final NamedParameterJdbcTemplate jdbc;

    public BuyerSessionService(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public IssuedSession createSession(String requestedDisplayName, boolean simulated) {
        UUID buyerId = UUID.randomUUID();
        byte[] rawBytes = new byte[32];
        SECURE_RANDOM.nextBytes(rawBytes);
        String token = "de_" + Base64.getUrlEncoder().withoutPadding().encodeToString(rawBytes);
        String tokenHash = HashUtils.sha256Hex(token);
        String displayName = (requestedDisplayName == null || requestedDisplayName.isBlank())
                ? "Buyer-" + buyerId.toString().substring(0, 6).toUpperCase()
                : requestedDisplayName.trim();

        String sql = """
                INSERT INTO buyer_sessions (id, token_hash, display_name, is_simulated, created_at)
                VALUES (:id, :tokenHash, :displayName, :simulated, clock_timestamp())
                RETURNING created_at
                """;
        Instant createdAt = jdbc.queryForObject(
                sql,
                new MapSqlParameterSource()
                        .addValue("id", buyerId)
                        .addValue("tokenHash", tokenHash)
                        .addValue("displayName", displayName)
                        .addValue("simulated", simulated),
                (rs, rowNum) -> rs.getTimestamp("created_at").toInstant()
        );

        return new IssuedSession(buyerId, token, displayName, simulated, createdAt);
    }

    public BuyerSession requireBuyer(String tokenHeader) {
        if (tokenHeader == null || tokenHeader.isBlank()) {
            throw new UnauthorizedException("MISSING_SESSION", "Missing X-Buyer-Session header");
        }
        String tokenHash = HashUtils.sha256Hex(tokenHeader.trim());
        String sql = """
                SELECT id, display_name, is_simulated, created_at
                FROM buyer_sessions
                WHERE token_hash = :tokenHash
                """;
        List<BuyerSession> matches = jdbc.query(
                sql,
                new MapSqlParameterSource("tokenHash", tokenHash),
                (rs, rowNum) -> new BuyerSession(
                        UUID.fromString(rs.getString("id")),
                        rs.getString("display_name"),
                        rs.getBoolean("is_simulated"),
                        toInstant(rs.getTimestamp("created_at"))
                )
        );
        if (matches.isEmpty()) {
            throw new UnauthorizedException("INVALID_SESSION", "Invalid or unknown buyer session token");
        }
        return matches.getFirst();
    }

    private static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }

    public record IssuedSession(
            UUID buyerId,
            String sessionToken,
            String displayName,
            boolean simulated,
            Instant createdAt
    ) {}
}
