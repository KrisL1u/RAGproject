package com.yizhaoqi.smartpai.debug;

import java.util.List;
import java.util.Map;

public record RagDebugReport(
        String generatedAt,
        String query,
        String requestedUserIdentifier,
        String resolvedUserId,
        String resolvedUsername,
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
        String errorMessage
) {
}
