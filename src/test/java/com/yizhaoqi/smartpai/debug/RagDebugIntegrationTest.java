package com.yizhaoqi.smartpai.debug;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yizhaoqi.smartpai.repository.UserRepository;
import com.yizhaoqi.smartpai.service.ChatHandler;
import com.yizhaoqi.smartpai.service.HybridSearchService;
import com.yizhaoqi.smartpai.service.LlmProviderRouter;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertNull;

@SpringBootTest
class RagDebugIntegrationTest {
    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private HybridSearchService hybridSearchService;

    @Autowired
    private ChatHandler chatHandler;

    @Autowired
    private LlmProviderRouter llmProviderRouter;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void generatesObservableRagReport() throws Exception {
        String user = System.getProperty("debug.rag.user");
        Assumptions.assumeTrue(user != null && !user.isBlank(),
                "Set -Ddebug.rag.user=<username or userId> to run the real-environment RAG debug test.");

        RagDebugExecutor executor = new RagDebugExecutor(
                redisTemplate,
                userRepository,
                hybridSearchService,
                chatHandler,
                llmProviderRouter,
                objectMapper
        );

        RagDebugReport report = executor.execute(RagDebugRequest.fromSystemProperties());
        Path reportPath = executor.writeReport(report);
        executor.printSummary(report, reportPath);

        assertNull(
                report.failureStage(),
                () -> "RAG debug failed at stage=" + report.failureStage()
                        + ", error=" + report.errorMessage()
                        + ", report=" + reportPath
        );
    }
}
