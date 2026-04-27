package com.yizhaoqi.smartpai.debug;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.yizhaoqi.smartpai.entity.SearchResult;
import com.yizhaoqi.smartpai.model.User;
import com.yizhaoqi.smartpai.repository.UserRepository;
import com.yizhaoqi.smartpai.service.ChatHandler;
import com.yizhaoqi.smartpai.service.HybridSearchService;
import com.yizhaoqi.smartpai.service.LlmProviderRouter;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

class RagDebugExecutor {
    private static final int TOP_K = 5;
    private static final long LLM_TIMEOUT_SECONDS = 180L;

    private final StringRedisTemplate redisTemplate;
    private final UserRepository userRepository;
    private final HybridSearchService hybridSearchService;
    private final ChatHandler chatHandler;
    private final LlmProviderRouter llmProviderRouter;
    private final ObjectMapper objectMapper;

    RagDebugExecutor(StringRedisTemplate redisTemplate,
                     UserRepository userRepository,
                     HybridSearchService hybridSearchService,
                     ChatHandler chatHandler,
                     LlmProviderRouter llmProviderRouter,
                     ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.userRepository = userRepository;
        this.hybridSearchService = hybridSearchService;
        this.chatHandler = chatHandler;
        this.llmProviderRouter = llmProviderRouter;
        this.objectMapper = objectMapper;
    }

    RagDebugReport execute(RagDebugRequest request) {
        Objects.requireNonNull(request, "request must not be null");

        String failureStage = null;
        String errorMessage = null;
        ResolvedUser resolvedUser = null;
        String conversationId = request.conversationId();
        String rawRedisHistory = null;
        List<Map<String, Object>> parsedRedisHistory = List.of();
        List<Map<String, String>> normalizedHistory = List.of();
        List<Float> queryEmbedding = List.of();
        Integer embeddingDimension = null;
        Boolean textOnlyFallback = Boolean.FALSE;
        List<RagDebugCandidate> firstPassCandidates = List.of();
        List<RagDebugCandidate> filteredCandidates = List.of();
        List<RagDebugCandidate> rescoredCandidates = List.of();
        List<RagDebugCandidate> topKCandidates = List.of();
        String contextText = "";
        Map<Integer, Map<String, Object>> referenceMappings = Map.of();
        List<Map<String, String>> messages = List.of();
        Map<String, Object> llmRequest = Map.of();
        List<String> llmChunks = List.of();
        String finalAnswer = "";

        try {
            resolvedUser = resolveUser(request.userIdentifier());
            conversationId = resolveConversationId(request, resolvedUser);
        } catch (Exception exception) {
            failureStage = "conversation_resolution";
            errorMessage = exception.getMessage();
            return buildReport(request, resolvedUser, conversationId, rawRedisHistory, parsedRedisHistory, normalizedHistory,
                    queryEmbedding, embeddingDimension, textOnlyFallback, firstPassCandidates, filteredCandidates,
                    rescoredCandidates, topKCandidates, contextText, referenceMappings, messages, llmRequest, llmChunks,
                    finalAnswer, failureStage, errorMessage);
        }

        try {
            rawRedisHistory = readConversationHistory(conversationId);
            parsedRedisHistory = parseRedisHistory(rawRedisHistory);
            normalizedHistory = normalizeHistory(parsedRedisHistory);
        } catch (Exception exception) {
            failureStage = "redis_history";
            errorMessage = exception.getMessage();
            return buildReport(request, resolvedUser, conversationId, rawRedisHistory, parsedRedisHistory, normalizedHistory,
                    queryEmbedding, embeddingDimension, textOnlyFallback, firstPassCandidates, filteredCandidates,
                    rescoredCandidates, topKCandidates, contextText, referenceMappings, messages, llmRequest, llmChunks,
                    finalAnswer, failureStage, errorMessage);
        }

        try {
            queryEmbedding = hybridSearchService.debugEmbedQueryVector(request.query(), resolvedUser.userId());
            embeddingDimension = queryEmbedding != null ? queryEmbedding.size() : 0;
        } catch (Exception exception) {
            failureStage = "query_embedding";
            errorMessage = exception.getMessage();
            return buildReport(request, resolvedUser, conversationId, rawRedisHistory, parsedRedisHistory, normalizedHistory,
                    queryEmbedding, embeddingDimension, textOnlyFallback, firstPassCandidates, filteredCandidates,
                    rescoredCandidates, topKCandidates, contextText, referenceMappings, messages, llmRequest, llmChunks,
                    finalAnswer, failureStage, errorMessage);
        }

        try {
            HybridSearchService.SearchDebugSnapshot searchSnapshot = hybridSearchService.debugSearchWithPermission(
                    request.query(),
                    resolvedUser.userId(),
                    TOP_K,
                    queryEmbedding
            );
            textOnlyFallback = searchSnapshot.textOnlyFallback();
            firstPassCandidates = toCandidates(searchSnapshot.firstPassCandidates());
            filteredCandidates = toCandidates(searchSnapshot.filteredCandidates());
            rescoredCandidates = toCandidates(searchSnapshot.rescoredCandidates());
            topKCandidates = toCandidates(searchSnapshot.topKCandidates());

            ChatHandler.ContextBuildSnapshot contextSnapshot = chatHandler.debugBuildContextSnapshot(
                    searchSnapshot.topKCandidates(),
                    request.query()
            );
            contextText = contextSnapshot.contextText();
            referenceMappings = serializeReferenceMappings(contextSnapshot.referenceMappings());

            messages = llmProviderRouter.debugBuildMessages(request.query(), contextText, normalizedHistory);
            llmRequest = llmProviderRouter.debugBuildRequest(request.query(), contextText, normalizedHistory);
        } catch (Exception exception) {
            failureStage = "retrieval_or_prompt";
            errorMessage = exception.getMessage();
            return buildReport(request, resolvedUser, conversationId, rawRedisHistory, parsedRedisHistory, normalizedHistory,
                    queryEmbedding, embeddingDimension, textOnlyFallback, firstPassCandidates, filteredCandidates,
                    rescoredCandidates, topKCandidates, contextText, referenceMappings, messages, llmRequest, llmChunks,
                    finalAnswer, failureStage, errorMessage);
        }

        try {
            List<String> chunkCollector = new ArrayList<>();
            StringBuilder answerBuilder = new StringBuilder();
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<Throwable> llmError = new AtomicReference<>();

            llmProviderRouter.streamResponse(
                    resolvedUser.userId(),
                    request.query(),
                    contextText,
                    normalizedHistory,
                    chunk -> {
                        chunkCollector.add(chunk);
                        answerBuilder.append(chunk);
                    },
                    error -> {
                        llmError.set(error);
                        latch.countDown();
                    },
                    latch::countDown
            );

            boolean completed = latch.await(LLM_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            llmChunks = List.copyOf(chunkCollector);
            finalAnswer = answerBuilder.toString();
            if (!completed) {
                throw new IllegalStateException("等待大模型流式响应超时");
            }
            if (llmError.get() != null) {
                throw new RuntimeException(llmError.get().getMessage(), llmError.get());
            }
        } catch (Exception exception) {
            failureStage = "llm_generation";
            errorMessage = exception.getMessage();
        }

        return buildReport(request, resolvedUser, conversationId, rawRedisHistory, parsedRedisHistory, normalizedHistory,
                queryEmbedding, embeddingDimension, textOnlyFallback, firstPassCandidates, filteredCandidates,
                rescoredCandidates, topKCandidates, contextText, referenceMappings, messages, llmRequest, llmChunks,
                finalAnswer, failureStage, errorMessage);
    }

    Path writeReport(RagDebugReport report) throws IOException {
        Path targetDir = Path.of("target");
        Files.createDirectories(targetDir);
        String timestamp = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(java.time.ZoneId.systemDefault()).format(Instant.now());
        Path reportPath = targetDir.resolve("rag-debug-report-" + timestamp + ".json");
        objectMapper.writerWithDefaultPrettyPrinter().writeValue(reportPath.toFile(), report);
        return reportPath.toAbsolutePath();
    }

    void printSummary(RagDebugReport report, Path reportPath) {
        System.out.println("=== RAG Debug Summary ===");
        System.out.printf("User: requested=%s resolvedUsername=%s resolvedUserId=%s%n",
                report.requestedUserIdentifier(), report.resolvedUsername(), report.resolvedUserId());
        System.out.printf("ConversationId: %s%n", report.conversationId());
        System.out.printf("History messages: %d%n", report.normalizedHistory() != null ? report.normalizedHistory().size() : 0);
        System.out.printf("Embedding dimension: %s, preview=%s%n",
                report.embeddingDimension(),
                previewEmbedding(report.queryEmbedding()));
        System.out.printf("Candidates: firstPass=%d filtered=%d rescored=%d topK=%d textOnlyFallback=%s%n",
                sizeOf(report.firstPassCandidates()),
                sizeOf(report.filteredCandidates()),
                sizeOf(report.rescoredCandidates()),
                sizeOf(report.topKCandidates()),
                report.textOnlyFallback());
        for (RagDebugCandidate candidate : report.topKCandidates()) {
            System.out.printf("Top%d file=%s chunk=%s page=%s score=%s mode=%s%n",
                    candidate.rank(),
                    candidate.fileName(),
                    candidate.chunkId(),
                    candidate.pageNumber(),
                    candidate.score(),
                    candidate.retrievalMode());
        }
        System.out.printf("Prompt messages=%d contextLength=%d%n",
                report.messages() != null ? report.messages().size() : 0,
                report.contextText() != null ? report.contextText().length() : 0);
        System.out.println("Final answer:");
        System.out.println(report.finalAnswer());
        if (report.failureStage() != null) {
            System.out.printf("Failure stage: %s%nError: %s%n", report.failureStage(), report.errorMessage());
        }
        System.out.printf("Report: %s%n", reportPath);
    }

    ResolvedUser resolveUser(String identifier) {
        if (identifier == null || identifier.isBlank()) {
            throw new IllegalArgumentException("缺少 -Ddebug.rag.user 参数，请传入 username 或 userId");
        }

        if (identifier.chars().allMatch(Character::isDigit)) {
            User byId = userRepository.findById(Long.parseLong(identifier)).orElse(null);
            if (byId != null) {
                return new ResolvedUser(byId.getId().toString(), byId.getUsername());
            }
        }

        User byUsername = userRepository.findByUsername(identifier)
                .orElseThrow(() -> new IllegalArgumentException("未找到目标用户: " + identifier));
        return new ResolvedUser(byUsername.getId().toString(), byUsername.getUsername());
    }

    String resolveConversationId(RagDebugRequest request, ResolvedUser resolvedUser) {
        if (request.conversationId() != null && !request.conversationId().isBlank()) {
            return sanitizeConversationId(request.conversationId());
        }
        String currentConversationKey = "user:" + resolvedUser.userId() + ":current_conversation";
        String conversationId = redisTemplate.opsForValue().get(currentConversationKey);
        if (conversationId == null || conversationId.isBlank()) {
            throw new IllegalStateException("目标用户缺少活跃会话，请确认 Redis 键 " + currentConversationKey + " 已存在");
        }
        return sanitizeConversationId(conversationId);
    }

    private String readConversationHistory(String conversationId) {
        String raw = redisTemplate.opsForValue().get("conversation:" + conversationId);
        return raw == null ? "[]" : String.valueOf(raw);
    }

    private String sanitizeConversationId(String conversationId) {
        String trimmed = conversationId.trim();
        if (trimmed.length() >= 2 && trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
            return trimmed.substring(1, trimmed.length() - 1);
        }
        return trimmed;
    }

    private List<Map<String, Object>> parseRedisHistory(String rawRedisHistory) throws IOException {
        if (rawRedisHistory == null || rawRedisHistory.isBlank()) {
            return List.of();
        }
        return objectMapper.readValue(rawRedisHistory, new TypeReference<List<Map<String, Object>>>() {});
    }

    private List<Map<String, String>> normalizeHistory(List<Map<String, Object>> rawHistory) {
        List<Map<String, String>> normalized = new ArrayList<>();
        for (Map<String, Object> item : rawHistory) {
            Map<String, String> value = new LinkedHashMap<>();
            value.put("role", String.valueOf(item.getOrDefault("role", "")));
            value.put("content", String.valueOf(item.getOrDefault("content", "")));
            Object timestamp = item.get("timestamp");
            if (timestamp != null) {
                value.put("timestamp", String.valueOf(timestamp));
            }
            normalized.add(value);
        }
        return normalized;
    }

    private List<RagDebugCandidate> toCandidates(List<SearchResult> searchResults) {
        List<RagDebugCandidate> candidates = new ArrayList<>();
        for (int index = 0; index < searchResults.size(); index++) {
            candidates.add(RagDebugCandidate.from(index + 1, searchResults.get(index)));
        }
        return List.copyOf(candidates);
    }

    private Map<Integer, Map<String, Object>> serializeReferenceMappings(Map<Integer, ChatHandler.ReferenceInfo> referenceMappings) {
        Map<Integer, Map<String, Object>> serialized = new LinkedHashMap<>();
        for (Map.Entry<Integer, ChatHandler.ReferenceInfo> entry : referenceMappings.entrySet()) {
            ChatHandler.ReferenceInfo detail = entry.getValue();
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("fileMd5", detail.fileMd5());
            item.put("fileName", detail.fileName());
            item.put("pageNumber", detail.pageNumber());
            item.put("anchorText", detail.anchorText());
            item.put("retrievalMode", detail.retrievalMode());
            item.put("retrievalLabel", detail.retrievalLabel());
            item.put("retrievalQuery", detail.retrievalQuery());
            item.put("matchedChunkText", detail.matchedChunkText());
            item.put("evidenceSnippet", detail.evidenceSnippet());
            item.put("score", detail.score());
            item.put("chunkId", detail.chunkId());
            serialized.put(entry.getKey(), item);
        }
        return Map.copyOf(serialized);
    }

    private RagDebugReport buildReport(RagDebugRequest request,
                                       ResolvedUser resolvedUser,
                                       String conversationId,
                                       String rawRedisHistory,
                                       List<Map<String, Object>> parsedRedisHistory,
                                       List<Map<String, String>> normalizedHistory,
                                       List<Float> queryEmbedding,
                                       Integer embeddingDimension,
                                       Boolean textOnlyFallback,
                                       List<RagDebugCandidate> firstPassCandidates,
                                       List<RagDebugCandidate> filteredCandidates,
                                       List<RagDebugCandidate> rescoredCandidates,
                                       List<RagDebugCandidate> topKCandidates,
                                       String contextText,
                                       Map<Integer, Map<String, Object>> referenceMappings,
                                       List<Map<String, String>> messages,
                                       Map<String, Object> llmRequest,
                                       List<String> llmChunks,
                                       String finalAnswer,
                                       String failureStage,
                                       String errorMessage) {
        return new RagDebugReport(
                Instant.now().toString(),
                request.query(),
                request.userIdentifier(),
                resolvedUser != null ? resolvedUser.userId() : null,
                resolvedUser != null ? resolvedUser.username() : null,
                conversationId,
                rawRedisHistory,
                parsedRedisHistory,
                normalizedHistory,
                queryEmbedding,
                embeddingDimension,
                textOnlyFallback,
                firstPassCandidates,
                filteredCandidates,
                rescoredCandidates,
                topKCandidates,
                contextText,
                referenceMappings,
                messages,
                llmRequest,
                llmChunks,
                finalAnswer,
                failureStage,
                errorMessage
        );
    }

    private int sizeOf(List<?> values) {
        return values == null ? 0 : values.size();
    }

    private String previewEmbedding(List<Float> queryEmbedding) {
        if (queryEmbedding == null || queryEmbedding.isEmpty()) {
            return "[]";
        }
        int previewSize = Math.min(8, queryEmbedding.size());
        return queryEmbedding.subList(0, previewSize).toString();
    }

    record ResolvedUser(String userId, String username) {
    }
}
