package com.hitesh.notificationservice.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

@Component
public class ServiceJwtAuthFilter extends OncePerRequestFilter {

    private static final String BEARER_PREFIX = "Bearer ";
    private static final String INTERNAL_HEADER = "X-Internal-Service-Secret";

    private final boolean requireAuth;
    private final String jwtSecret;
    private final String internalServiceSecret;
    private final ObjectMapper objectMapper;

    public ServiceJwtAuthFilter(
            @Value("${app.security.require-auth:true}") boolean requireAuth,
            @Value("${app.security.jwt-secret:scaler-ecomm-super-secret-jwt-key-2026}") String jwtSecret,
            @Value("${app.security.internal-service-secret:scaler-ecomm-internal-secret-2026}") String internalServiceSecret,
            ObjectMapper objectMapper
    ) {
        this.requireAuth = requireAuth;
        this.jwtSecret = jwtSecret;
        this.internalServiceSecret = internalServiceSecret;
        this.objectMapper = objectMapper;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        if (!requireAuth || HttpMethod.OPTIONS.matches(request.getMethod())) {
            filterChain.doFilter(request, response);
            return;
        }

        String internalSecret = request.getHeader(INTERNAL_HEADER);
        if (internalSecret != null && MessageDigest.isEqual(
                internalSecret.getBytes(StandardCharsets.UTF_8),
                internalServiceSecret.getBytes(StandardCharsets.UTF_8)
        )) {
            filterChain.doFilter(request, response);
            return;
        }

        String authHeader = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (authHeader == null || !authHeader.startsWith(BEARER_PREFIX)) {
            writeError(response, HttpStatus.UNAUTHORIZED, "Authentication required", request.getRequestURI());
            return;
        }

        Optional<JwtClaims> claimsOpt = parseJwt(authHeader.substring(BEARER_PREFIX.length()).trim());
        if (claimsOpt.isEmpty()) {
            writeError(response, HttpStatus.UNAUTHORIZED, "Invalid or expired access token", request.getRequestURI());
            return;
        }

        JwtClaims claims = claimsOpt.get();
        String path = request.getRequestURI();
        if (path.startsWith("/api/v1/notifications/user/")) {
            String requestedUserId = path.substring("/api/v1/notifications/user/".length());
            if (!claims.isAdmin() && !claims.matchesUser(requestedUserId)) {
                writeError(response, HttpStatus.FORBIDDEN, "Access denied for user notifications", path);
                return;
            }
        }

        filterChain.doFilter(request, response);
    }

    private Optional<JwtClaims> parseJwt(String token) {
        String[] parts = token.split("\\.");
        if (parts.length != 3) {
            return Optional.empty();
        }
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(jwtSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            String expected = Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(mac.doFinal((parts[0] + "." + parts[1]).getBytes(StandardCharsets.UTF_8)));
            if (!MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8), parts[2].getBytes(StandardCharsets.UTF_8))) {
                return Optional.empty();
            }
            JsonNode claims = objectMapper.readTree(Base64.getUrlDecoder().decode(parts[1]));
            long exp = claims.hasNonNull("exp") ? claims.get("exp").asLong() : 0L;
            if (exp <= Instant.now().getEpochSecond()) {
                return Optional.empty();
            }
            String sub = claims.hasNonNull("sub") ? claims.get("sub").asText() : null;
            String email = claims.hasNonNull("email") ? claims.get("email").asText() : null;
            Set<String> roles = new HashSet<>();
            if (claims.has("roles") && claims.get("roles").isArray()) {
                for (JsonNode r : claims.get("roles")) {
                    roles.add(r.asText());
                }
            }
            return Optional.of(new JwtClaims(sub, email, roles));
        } catch (Exception ex) {
            return Optional.empty();
        }
    }

    private void writeError(HttpServletResponse response, HttpStatus status, String message, String path) throws IOException {
        response.setStatus(status.value());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        objectMapper.writeValue(response.getWriter(), Map.of(
                "timestamp", Instant.now().toString(),
                "status", status.value(),
                "error", status.getReasonPhrase(),
                "message", message,
                "path", path
        ));
    }

    private record JwtClaims(String sub, String email, Set<String> roles) {
        boolean isAdmin() {
            return roles.contains("ROLE_ADMIN");
        }

        boolean matchesUser(String requested) {
            return (sub != null && sub.equalsIgnoreCase(requested))
                    || (email != null && email.equalsIgnoreCase(requested));
        }
    }
}
