package com.dropengine.api.config;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

@Component
public class ReplicaHeaderFilter extends OncePerRequestFilter {

    public static final String REPLICA_HEADER = "X-DropEngine-Replica";

    private final DropEngineProperties properties;

    public ReplicaHeaderFilter(DropEngineProperties properties) {
        this.properties = properties;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        response.setHeader(REPLICA_HEADER, properties.replicaId());
        filterChain.doFilter(request, response);
    }
}
