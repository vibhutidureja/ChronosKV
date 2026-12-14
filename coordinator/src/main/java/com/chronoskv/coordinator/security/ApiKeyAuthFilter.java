package com.chronoskv.coordinator.security;

import com.chronoskv.coordinator.config.ClusterProperties;
import com.chronoskv.coordinator.security.TokenBucketRateLimiter.ConsumeResult;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Enforces X-API-Key authentication and per-client Token Bucket rate limiting on /api/v1/** routes.
 */
@Component
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    public static final String API_KEY_HEADER = "X-API-Key";

    private final Set<String> validApiKeys;
    private final TokenBucketRateLimiter rateLimiter;

    public ApiKeyAuthFilter(ClusterProperties properties) {
        this.validApiKeys = new HashSet<>(properties.getApiKeys());
        this.rateLimiter = new TokenBucketRateLimiter(
                properties.getRateLimit().getCapacity(),
                properties.getRateLimit().getRefillPerSecond());
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return !path.startsWith("/api/v1/");
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {

        String apiKey = request.getHeader(API_KEY_HEADER);
        if (apiKey == null || !validApiKeys.contains(apiKey)) {
            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.getWriter().write("{\"error\":\"Unauthorized\",\"message\":\"Missing or invalid X-API-Key\"}");
            return;
        }

        String clientIdentity = apiKey + ":" + request.getRemoteAddr();
        ConsumeResult result = rateLimiter.tryConsume(clientIdentity);
        response.setHeader("X-RateLimit-Limit", String.valueOf(rateLimiter.getCapacity()));
        response.setHeader("X-RateLimit-Remaining", String.valueOf(result.remainingTokens()));

        if (!result.allowed()) {
            response.setStatus(429);
            response.setHeader("Retry-After", String.valueOf(result.retryAfterSeconds()));
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.getWriter().write("{\"error\":\"Too Many Requests\",\"message\":\"Rate limit exceeded\"}");
            return;
        }

        filterChain.doFilter(request, response);
    }
}
