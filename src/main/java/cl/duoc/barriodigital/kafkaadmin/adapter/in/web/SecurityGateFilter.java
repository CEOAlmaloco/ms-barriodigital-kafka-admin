package cl.duoc.barriodigital.kafkaadmin.adapter.in.web;

import cl.duoc.barriodigital.kafkaadmin.adapter.in.web.dto.ErrorBody;

import tools.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Rol Admin (403). Corre después de {@code ServiceIdentityFilter}: los {@code X-User-*} que lee ya salen de la
 * identidad firmada por el BFF; sin ella la llamada ni llega aquí (401).
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 5)
public class SecurityGateFilter extends OncePerRequestFilter {

    private final ObjectMapper mapper;

    public SecurityGateFilter(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String uri = request.getRequestURI();
        return uri == null || !uri.startsWith("/api/kafka/");
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain chain
    ) throws ServletException, IOException {
        if (!AdminCaller.isAdmin(request.getHeader(AdminCaller.HEADER_USER_ROLES))) {
            write(response, 403, AdminCaller.FORBIDDEN_MESSAGE, request.getRequestURI());
            return;
        }
        chain.doFilter(request, response);
    }

    private void write(HttpServletResponse response, int status, String message, String path) throws IOException {
        response.setStatus(status);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        mapper.writeValue(response.getOutputStream(), ErrorBody.of(status, message, path));
    }
}
