package cl.duoc.barriodigital.kafkaadmin.adapter.in.web;

import cl.duoc.barriodigital.kafkaadmin.application.usecase.ConsumerGroupService;
import cl.duoc.barriodigital.kafkaadmin.application.usecase.DltService;
import cl.duoc.barriodigital.kafkaadmin.application.usecase.TopicService;
import cl.duoc.barriodigital.kafkaadmin.infrastructure.security.ServiceIdentityFilter;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Con la identidad exigida, una llamada directa con headers de identidad falsos no llega ni al control de rol. */
@WebMvcTest(controllers = TopicController.class, properties = "barriodigital.edge.identity-required=true")
@Import({ServiceIdentityFilter.class, SecurityGateFilter.class, ApiExceptionHandler.class})
class ServiceIdentityMvcTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private TopicService topicService;

    @MockitoBean
    private ConsumerGroupService consumerGroupService;

    @MockitoBean
    private DltService dltService;

    @Test
    void headersDeIdentidadSinTokenResponden401() throws Exception {
        mvc.perform(get("/api/kafka/topics")
                        .header("X-User-Id", "intruso")
                        .header(AdminCaller.HEADER_USER_ROLES, "Admin"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401))
                .andExpect(jsonPath("$.message").value(ServiceIdentityFilter.UNAUTHORIZED_MESSAGE))
                .andExpect(jsonPath("$.path").value("/api/kafka/topics"));
        verify(topicService, never()).listTopics();
    }
}