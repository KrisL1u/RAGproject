package com.yizhaoqi.smartpai.debug;

import com.yizhaoqi.smartpai.entity.SearchResult;

public record RagDebugCandidate(
        int rank,
        String fileMd5,
        String fileName,
        Integer chunkId,
        Integer pageNumber,
        Double score,
        String retrievalMode,
        String textPreview,
        String fullText
) {
    private static final int PREVIEW_MAX_LEN = 200;

    public static RagDebugCandidate from(int rank, SearchResult result) {
        String fullText = result.getMatchedChunkText() != null ? result.getMatchedChunkText() : result.getTextContent();
        return new RagDebugCandidate(
                rank,
                result.getFileMd5(),
                result.getFileName(),
                result.getChunkId(),
                result.getPageNumber(),
                result.getScore(),
                result.getRetrievalMode(),
                toPreview(fullText),
                fullText
        );
    }

    private static String toPreview(String text) {
        if (text == null || text.isBlank()) {
            return "";
        }
        String normalized = text.replaceAll("\\s+", " ").trim();
        if (normalized.length() <= PREVIEW_MAX_LEN) {
            return normalized;
        }
        return normalized.substring(0, PREVIEW_MAX_LEN) + "…";
    }
}
