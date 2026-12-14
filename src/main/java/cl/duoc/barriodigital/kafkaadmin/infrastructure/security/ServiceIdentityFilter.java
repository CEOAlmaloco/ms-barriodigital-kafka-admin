package cl.duoc.barriodigital.kafkaadmin.infrastructure.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.RSAPublicKeySpec;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Identidad firmada entre servicios (EP3.5-07). Toda llamada, salvo la salud, debe traer
 * {@code Authorization: Bearer} emitido por el BFF con audiencia {@code kafka-admin}. Sin token valido responde 401 y no se
 * lee ningun {@code X-User-*}. Con token valido, esos headers salen del claim {@code hdr}: lo que venga en la red
 * se descarta. Las claves publicas se leen del JWKS del BFF y se refrescan solas, asi una rotacion no corta el servicio.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class ServiceIdentityFilter extends OncePerRequestFilter {

    public static final String UNAUTHORIZED_MESSAGE = "Identidad interna invalida";
    public static final String UNAVAILABLE_MESSAGE = "No se pudo verificar la identidad interna";

    private static final Logger LOG = LoggerFactory.getLogger(ServiceIdentityFilter.class);
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final long SKEW_SECONDS = 10;
    private static final List<String> DROPPED = List.of("x-user-", "x-source-ip", "x-internal-token");

    private final boolean required;
    private final String audience;
    private final String issuer;
    private final JwksKeys keys;
    private final Clock clock;

    @Autowired
    public ServiceIdentityFilter(
            @Value("${barriodigital.edge.identity-required:true}") boolean required,
            @Value("${barriodigital.edge.audience:kafka-admin}") String audience,
            @Value("${barriodigital.edge.issuer:barriodigital-bff}") String issuer,
            @Value("${barriodigital.edge.jwks-url:http://bff:8080/internal/jwks.json}") String jwksUrl
    ) {
        this(required, audience, issuer, httpFetcher(jwksUrl), Clock.systemUTC());
    }

    ServiceIdentityFilter(boolean required, String audience, String issuer, Supplier<String> jwksFetcher, Clock clock) {
        this.required = required;
        this.audience = audience;
        this.issuer = issuer;
        this.clock = clock;
        this.keys = new JwksKeys(jwksFetcher, clock);
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String uri = request.getRequestURI();
        return !required || uri != null && (uri.equals("/actuator/health") || uri.startsWith("/actuator/health/"));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String authorization = request.getHeader("Authorization");
        if (authorization == null || !authorization.regionMatches(true, 0, "Bearer ", 0, 7)) {
            reject(request, response, 401, UNAUTHORIZED_MESSAGE);
            return;
        }
        Map<String, String> identity;
        try {
            identity = verify(authorization.substring(7).trim());
        } catch (KeysUnavailable ex) {
            reject(request, response, 503, UNAVAILABLE_MESSAGE);
            return;
        } catch (InvalidIdentity ex) {
            LOG.debug("Identidad interna rechazada: {}", ex.getMessage());
            reject(request, response, 401, UNAUTHORIZED_MESSAGE);
            return;
        }
        chain.doFilter(new IdentityRequest(request, identity), response);
    }

    private Map<String, String> verify(String token) {
        String[] parts = token.split("\\.", -1);
        if (parts.length != 3) {
            throw new InvalidIdentity("formato");
        }
        JsonNode header = parse(parts[0]);
        JsonNode claims = parse(parts[1]);
        if (!"RS256".equals(header.path("alg").asString(""))) {
            throw new InvalidIdentity("alg");
        }
        PublicKey key = keys.find(header.path("kid").asString(""));
        if (key == null) {
            if (keys.isEmpty()) {
                throw new KeysUnavailable();
            }
            throw new InvalidIdentity("kid desconocido");
        }
        try {
            Signature signature = Signature.getInstance("SHA256withRSA");
            signature.initVerify(key);
            signature.update((parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII));
            if (!signature.verify(Base64.getUrlDecoder().decode(parts[2]))) {
                throw new InvalidIdentity("firma");
            }
        } catch (InvalidIdentity ex) {
            throw ex;
        } catch (Exception ex) {
            throw new InvalidIdentity("firma");
        }
        if (!issuer.equals(claims.path("iss").asString(""))) {
            throw new InvalidIdentity("iss");
        }
        if (!hasAudience(claims.path("aud"))) {
            throw new InvalidIdentity("aud");
        }
        long now = clock.instant().getEpochSecond();
        if (!claims.path("exp").isNumber() || claims.path("exp").asLong() + SKEW_SECONDS < now) {
            throw new InvalidIdentity("exp");
        }
        if (claims.path("nbf").isNumber() && claims.path("nbf").asLong() - SKEW_SECONDS > now) {
            throw new InvalidIdentity("nbf");
        }
        Map<String, String> identity = new LinkedHashMap<>();
        JsonNode hdr = claims.path("hdr");
        for (Map.Entry<String, JsonNode> entry : hdr.properties()) {
            identity.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue().asString(""));
        }
        return identity;
    }

    private boolean hasAudience(JsonNode aud) {
        if (aud.isArray()) {
            for (JsonNode item : aud) {
                if (audience.equals(item.asString(""))) {
                    return true;
                }
            }
            return false;
        }
        return audience.equals(aud.asString(""));
    }

    private static JsonNode parse(String segment) {
        try {
            return JSON.readTree(Base64.getUrlDecoder().decode(segment));
        } catch (Exception ex) {
            throw new InvalidIdentity("json");
        }
    }

    private static void reject(HttpServletRequest request, HttpServletResponse response, int status, String message)
            throws IOException {
        response.setStatus(status);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setContentType("application/json");
        String error = status == 401 ? "Unauthorized" : "Service Unavailable";
        response.getWriter().write("{\"status\":%d,\"error\":\"%s\",\"message\":\"%s\",\"path\":\"%s\"}".formatted(
                status, error, message, escape(request.getRequestURI())));
    }

    private static String escape(String value) {
        return value == null ? "" : value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static Supplier<String> httpFetcher(String url) {
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        return () -> {
            try {
                HttpRequest request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(3)).GET().build();
                HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() != 200) {
                    throw new IllegalStateException("JWKS respondio " + response.statusCode());
                }
                return response.body();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(ex);
            } catch (IOException ex) {
                throw new IllegalStateException(ex);
            }
        };
    }

    private static final class InvalidIdentity extends RuntimeException {
        InvalidIdentity(String reason) {
            super(reason, null, false, false);
        }
    }

    private static final class KeysUnavailable extends RuntimeException {
        KeysUnavailable() {
            super("sin claves", null, false, false);
        }
    }

    /** Claves publicas por kid. Se refresca ante un kid nuevo o cada 10 minutos, sin saturar al BFF. */
    static final class JwksKeys {

        private static final long MIN_RETRY_MILLIS = 5_000;
        private static final long MAX_AGE_MILLIS = 600_000;

        private final Supplier<String> fetcher;
        private final Clock clock;
        private volatile Map<String, PublicKey> keys = Map.of();
        private volatile long fetchedAt;
        private volatile long lastAttempt;

        JwksKeys(Supplier<String> fetcher, Clock clock) {
            this.fetcher = fetcher;
            this.clock = clock;
        }

        boolean isEmpty() {
            return keys.isEmpty();
        }

        PublicKey find(String kid) {
            long now = clock.millis();
            boolean stale = now - fetchedAt > MAX_AGE_MILLIS;
            if (keys.get(kid) == null || stale) {
                refresh(now);
            }
            return keys.get(kid);
        }

        private synchronized void refresh(long now) {
            if (lastAttempt != 0 && now - lastAttempt < MIN_RETRY_MILLIS) {
                return;
            }
            lastAttempt = now;
            try {
                Map<String, PublicKey> loaded = new HashMap<>();
                KeyFactory factory = KeyFactory.getInstance("RSA");
                for (JsonNode jwk : JSON.readTree(fetcher.get()).path("keys")) {
                    if ("RSA".equals(jwk.path("kty").asString(""))) {
                        BigInteger n = new BigInteger(1, Base64.getUrlDecoder().decode(jwk.path("n").asString("")));
                        BigInteger e = new BigInteger(1, Base64.getUrlDecoder().decode(jwk.path("e").asString("")));
                        loaded.put(jwk.path("kid").asString(""), factory.generatePublic(new RSAPublicKeySpec(n, e)));
                    }
                }
                keys = Map.copyOf(loaded);
                fetchedAt = now;
            } catch (Exception ex) {
                LOG.warn("No se pudo leer el JWKS del BFF: {}", ex.getMessage());
            }
        }
    }

    /** Expone como headers solo la identidad firmada; descarta cualquier {@code X-User-*} que venga de la red. */
    private static final class IdentityRequest extends HttpServletRequestWrapper {

        private final Map<String, String> identity;

        IdentityRequest(HttpServletRequest request, Map<String, String> identity) {
            super(request);
            this.identity = identity;
        }

        private static boolean dropped(String name) {
            String lower = name.toLowerCase(Locale.ROOT);
            return DROPPED.stream().anyMatch(lower::startsWith);
        }

        @Override
        public String getHeader(String name) {
            if (dropped(name)) {
                return identity.get(name.toLowerCase(Locale.ROOT));
            }
            return super.getHeader(name);
        }

        @Override
        public Enumeration<String> getHeaders(String name) {
            if (dropped(name)) {
                String value = identity.get(name.toLowerCase(Locale.ROOT));
                return value == null ? Collections.emptyEnumeration() : Collections.enumeration(List.of(value));
            }
            return super.getHeaders(name);
        }

        @Override
        public Enumeration<String> getHeaderNames() {
            List<String> names = new ArrayList<>();
            for (String name : Collections.list(super.getHeaderNames())) {
                if (!dropped(name)) {
                    names.add(name);
                }
            }
            names.addAll(identity.keySet());
            return Collections.enumeration(names);
        }
    }
}