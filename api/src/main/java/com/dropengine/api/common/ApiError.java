package com.dropengine.api.common;

import java.time.Instant;

public record ApiError(
        String code,
        String message,
        int status,
        Instant timestamp
) {
    public static ApiError of(ApiException ex) {
        return new ApiError(ex.getCode(), ex.getMessage(), ex.getStatus().value(), Instant.now());
    }

    public static ApiError of(String code, String message, int status) {
        return new ApiError(code, message, status, Instant.now());
    }
}
