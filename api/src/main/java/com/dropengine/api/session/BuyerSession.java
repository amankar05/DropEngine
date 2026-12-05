package com.dropengine.api.session;

import java.time.Instant;
import java.util.UUID;

public record BuyerSession(
        UUID buyerId,
        String displayName,
        boolean simulated,
        Instant createdAt
) {}
