package cl.duoc.barriodigital.kafkaadmin.infrastructure.security;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import jakarta.servlet.http.HttpServletRequest;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ServiceIdentityFilterTest {

    private static final Instant NOW = Instant.parse("2026-12-14T12:00:00Z");
    private final AtomicReference<Instant> now = new AtomicReference<>(NOW);
    private final Clock clock = new Clock() {
        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now.get();
        }
    };

    private KeyPair keyA;
    private KeyPair keyB;
    private final AtomicReference<String> jwks = new AtomicReference<>();
    private final AtomicInteger fetches = new AtomicInteger();
    private ServiceIdentityFilter filter;

    @BeforeEach
    void setUp() throws Exception {
        keyA = newKey();
        keyB = newKey();
        jwks.set(jwksOf("kid-a", keyA));
        filter = newFilter(true);
    }

    private ServiceIdentityFilter newFilter(boolean required) {
        return new ServiceIdentityFilter(required, "kafka-admin", "barriodigital-bff", () -> {
            fetches.incrementAndGet();
            String body = jwks.get();
            if (body == null) {
                throw new IllegalStateException("BFF caido");
            }
            return body;
        }, clock);
    }

    private static KeyPair newKey() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        return generator.generateKeyPair();
    }

    private static String b64(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static String b64(String json) {
        return b64(json.getBytes(StandardCharsets.UTF_8));
    }

    private static String jwk(String kid, KeyPair pair) {
        RSAPublicKey key = (RSAPublicKey) pair.getPublic();
        return "{\"kty\":\"RSA\",\"kid\":\"%s\",\"n\":\"%s\",\"e\":\"%s\"}".formatted(kid,
                b64(unsigned(key.getModulus().toByteArray())), b64(unsigned(key.getPublicExponent().toByteArray())));
    }

    private static byte[] unsigned(byte[] bytes) {
        if (bytes.length > 1 && bytes[0] == 0) {
            return java.util.Arrays.copyOfRange(bytes, 1, bytes.length);
        }
        return bytes;
    }

    private static String jwksOf(String kid, KeyPair pair) {
        return "{\"keys\":[" + jwk(kid, pair) + "]}";
    }

    private static String token(String kid, KeyPair signer, String aud, long expEpoch, String hdr) throws Exception {
        String header = b64("{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"" + kid + "\"}");
        String payload = b64("{\"iss\":\"barriodigital-bff\",\"aud\":\"" + aud + "\",\"exp\":" + expEpoch
                + ",\"nbf\":" + (NOW.getEpochSecond() - 1) + ",\"hdr\":" + hdr + "}");
        Signature signature = Signature.getInstance("SHA256withRSA");
        signature.initSign(signer.getPrivate());
        signature.update((header + "." + payload).getBytes(StandardCharsets.US_ASCII));
        return header + "." + payload + "." + b64(signature.sign());
    }

    private String valid() throws Exception {
        return token("kid-a", keyA, "kafka-admin", NOW.getEpochSecond() + 60,
                "{\"X-User-Id\":\"u-1\",\"X-User-Roles\":\"Admin\",\"X-Source-Ip\":\"203.0.113.9\"}");
    }

    private MockHttpServletResponse run(MockHttpServletRequest request, MockFilterChain chain) throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, chain);
        return response;
    }

    private MockHttpServletRequest call(String bearer) {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/anything");
        if (bearer != null) {
            request.addHeader("Authorization", "Bearer " + bearer);
        }
        return request;
    }

    @Test
    void sinTokenConHeadersDeIdentidadFalsosResponde401() throws Exception {
        MockHttpServletRequest request = call(null);
        request.addHeader("X-User-Id", "intruso");
        request.addHeader("X-User-Roles", "Admin");
        MockFilterChain chain = new MockFilterChain();

        MockHttpServletResponse response = run(request, chain);

        assertEquals(401, response.getStatus());
        assertNull(chain.getRequest());
    }

    @Test
    void tokenValidoPasaYLaIdentidadSaleDelClaim() throws Exception {
        MockHttpServletRequest request = call(valid());
        request.addHeader("X-User-Roles", "Vecino");
        request.addHeader("X-User-Name", "falso");
        MockFilterChain chain = new MockFilterChain();

        assertEquals(200, run(request, chain).getStatus());

        HttpServletRequest seen = (HttpServletRequest) chain.getRequest();
        assertNotNull(seen);
        assertEquals("u-1", seen.getHeader("X-User-Id"));
        assertEquals("Admin", seen.getHeader("X-User-Roles"));
        assertEquals("203.0.113.9", seen.getHeader("X-Source-Ip"));
        assertNull(seen.getHeader("X-User-Name"));
    }

    @Test
    void tokenEmitidoParaOtroServicioNoSirve() throws Exception {
        String other = token("kid-a", keyA, "otro-servicio", NOW.getEpochSecond() + 60, "{\"X-User-Id\":\"u-1\"}");
        assertEquals(401, run(call(other), new MockFilterChain()).getStatus());
    }

    @Test
    void tokenVencidoResponde401() throws Exception {
        String expired = token("kid-a", keyA, "kafka-admin", NOW.getEpochSecond() - 120, "{\"X-User-Id\":\"u-1\"}");
        assertEquals(401, run(call(expired), new MockFilterChain()).getStatus());
    }

    @Test
    void firmaDeOtraClaveConElMismoKidResponde401() throws Exception {
        String forged = token("kid-a", keyB, "kafka-admin", NOW.getEpochSecond() + 60, "{\"X-User-Roles\":\"Admin\"}");
        assertEquals(401, run(call(forged), new MockFilterChain()).getStatus());
    }

    @Test
    void tokenBasuraResponde401() throws Exception {
        assertEquals(401, run(call("abc.def.ghi"), new MockFilterChain()).getStatus());
        assertEquals(401, run(call("no-es-jwt"), new MockFilterChain()).getStatus());
    }

    @Test
    void rotacion_unKidNuevoSeDescubreSinReiniciar() throws Exception {
        assertEquals(200, run(call(valid()), new MockFilterChain()).getStatus());
        assertEquals(1, fetches.get());
        jwks.set("{\"keys\":[" + jwk("kid-b", keyB) + "," + jwk("kid-a", keyA) + "]}");
        String rotated = token("kid-b", keyB, "kafka-admin", NOW.getEpochSecond() + 60, "{\"X-User-Id\":\"u-2\"}");

        now.set(NOW.plusSeconds(30));
        MockFilterChain chain = new MockFilterChain();

        assertEquals(200, run(call(rotated), chain).getStatus());
        assertEquals(2, fetches.get());
        assertEquals("u-2", ((HttpServletRequest) chain.getRequest()).getHeader("X-User-Id"));
        // la clave anterior sigue sirviendo mientras no se retire del JWKS
        assertEquals(200, run(call(valid()), new MockFilterChain()).getStatus());
    }

    @Test
    void kidDesconocidoNoSaturaAlBff() throws Exception {
        String unknown = token("kid-x", keyB, "kafka-admin", NOW.getEpochSecond() + 60, "{\"X-User-Id\":\"u\"}");
        assertEquals(401, run(call(unknown), new MockFilterChain()).getStatus());
        assertEquals(401, run(call(unknown), new MockFilterChain()).getStatus());
        assertEquals(401, run(call(unknown), new MockFilterChain()).getStatus());
        assertEquals(1, fetches.get());
    }
    @Test
    void sinClavesDelBffResponde503() throws Exception {
        jwks.set(null);
        assertEquals(503, run(call(valid()), new MockFilterChain()).getStatus());
    }

    @Test
    void saludNoExigeToken() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/actuator/health/readiness");
        MockFilterChain chain = new MockFilterChain();
        assertEquals(200, run(request, chain).getStatus());
        assertNotNull(chain.getRequest());
    }

    @Test
    void apagadoDejaPasarSinToken() throws Exception {
        filter = newFilter(false);
        MockFilterChain chain = new MockFilterChain();
        assertEquals(200, run(call(null), chain).getStatus());
        assertNotNull(chain.getRequest());
    }

    @Test
    void cuerpoDelErrorNoRevelaDetalle() throws Exception {
        String body = run(call(null), new MockFilterChain()).getContentAsString();
        assertTrue(body.contains(ServiceIdentityFilter.UNAUTHORIZED_MESSAGE));
        assertTrue(!body.contains("kid") && !body.contains("jwks"));
    }
}