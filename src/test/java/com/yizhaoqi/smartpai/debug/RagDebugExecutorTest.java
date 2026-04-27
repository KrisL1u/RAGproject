package com.yizhaoqi.smartpai.debug;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yizhaoqi.smartpai.repository.UserRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RagDebugExecutorTest {
    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private UserRepository userRepository;

    @Mock
    private ValueOperations<String, String> valueOperations;

    @Test
    void resolveConversationIdPrefersExplicitConversationId() {
        RagDebugExecutor executor = new RagDebugExecutor(redisTemplate, userRepository, null, null, null, new ObjectMapper());

        String conversationId = executor.resolveConversationId(
                new RagDebugRequest("tester", "conversation-123", RagDebugRequest.DEFAULT_QUERY),
                new RagDebugExecutor.ResolvedUser("42", "tester")
        );

        assertEquals("conversation-123", conversationId);
        verifyNoInteractions(redisTemplate);
    }

    @Test
    void resolveConversationIdFailsWhenCurrentConversationMissing() {
        RagDebugExecutor executor = new RagDebugExecutor(redisTemplate, userRepository, null, null, null, new ObjectMapper());
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get("user:42:current_conversation")).thenReturn(null);

        IllegalStateException exception = assertThrows(
                IllegalStateException.class,
                () -> executor.resolveConversationId(
                        new RagDebugRequest("tester", null, RagDebugRequest.DEFAULT_QUERY),
                        new RagDebugExecutor.ResolvedUser("42", "tester")
                )
        );

        assertTrue(exception.getMessage().contains("current_conversation"));
    }

    @Test
    void reportSerializationContainsRequiredFields() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();
        RagDebugReport report = new RagDebugReport(
                "2026-04-23T00:00:00Z",
                RagDebugRequest.DEFAULT_QUERY,
                "tester",
                "42",
                "tester",
                "conv-1",
                "[]",
                List.of(),
                List.of(Map.of("role", "user", "content", "历史消息")),
                List.of(0.1f, 0.2f),
                2,
                false,
                List.of(new RagDebugCandidate(1, "md5", "file.pdf", 1, 3, 0.88, "HYBRID", "preview", "full")),
                List.of(),
                List.of(),
                List.of(),
                "context",
                Map.of(1, Map.of("fileMd5", "md5")),
                List.of(Map.of("role", "system", "content", "prompt")),
                Map.of("model", "demo"),
                List.of("片段"),
                "答案",
                null,
                null
        );

        String json = objectMapper.writeValueAsString(report);

        assertTrue(json.contains("\"queryEmbedding\""));
        assertTrue(json.contains("\"firstPassCandidates\""));
        assertTrue(json.contains("\"messages\""));
        assertTrue(json.contains("\"finalAnswer\""));
    }
}
