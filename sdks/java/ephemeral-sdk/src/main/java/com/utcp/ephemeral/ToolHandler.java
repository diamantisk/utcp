package com.utcp.ephemeral;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Functional interface for tool execution handlers.
 * Handlers receive input parameters and return output as a CompletableFuture.
 */
@FunctionalInterface
public interface ToolHandler {
    /**
     * Execute the tool with the given parameters.
     *
     * @param params Input parameters as a map
     * @return CompletableFuture containing the output result
     */
    CompletableFuture<Map<String, Object>> execute(Map<String, Object> params);
}
