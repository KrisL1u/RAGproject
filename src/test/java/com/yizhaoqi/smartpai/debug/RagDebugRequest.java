package com.yizhaoqi.smartpai.debug;

public record RagDebugRequest(
        String userIdentifier,
        String conversationId,
        String query
) {
    public static final String DEFAULT_QUERY = "超构表面的发展";

    public static RagDebugRequest fromSystemProperties() {
        return new RagDebugRequest(
                System.getProperty("debug.rag.user"),
                System.getProperty("debug.rag.conversationId"),
                System.getProperty("debug.rag.query", DEFAULT_QUERY)
        );
    }
}
