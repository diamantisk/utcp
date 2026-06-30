package com.utcp.ephemeral.examples;

import com.utcp.ephemeral.ClientConfig;
import com.utcp.ephemeral.EphemeralClient;
import com.utcp.ephemeral.types.Param;
import com.utcp.ephemeral.types.ParamType;
import com.utcp.ephemeral.types.ToolInterface;
import com.utcp.ephemeral.types.ToolMetadata;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Example: Server-side file search tool.
 *
 * This example demonstrates how to register a file search tool that:
 * - Searches local server files
 * - Supports glob patterns
 * - Returns file paths, sizes, and modification times
 */
public class FileSearchExample {
    public static void main(String[] args) throws Exception {
        // Configuration
        ClientConfig config = ClientConfig.builder("localhost:50053")
            .sessionId("server_session_" + UUID.randomUUID())
            .jwtToken(System.getenv("EPHEMERAL_JWT_TOKEN"))
            .toolPrefix("server")
            .build();

        // Create client
        EphemeralClient client = new EphemeralClient(config);
        client.connect();

        // Define tool interface
        ToolInterface fileSearchInterface = ToolInterface.builder(
            "Search files on the server using glob patterns"
        )
            .addInputParam(Param.builder("query", ParamType.STRING)
                .description("Search query or glob pattern (e.g., '*.java', 'config.*')")
                .required(true)
                .build())
            .addInputParam(Param.builder("base_path", ParamType.STRING)
                .description("Base directory to search (default: current directory)")
                .required(false)
                .defaultValue(".")
                .build())
            .addInputParam(Param.builder("max_results", ParamType.INTEGER)
                .description("Maximum number of results to return")
                .required(false)
                .defaultValue(50)
                .build())
            .addOutputParam(Param.builder("results", ParamType.ARRAY)
                .description("Array of matching files")
                .build())
            .addOutputParam(Param.builder("total", ParamType.INTEGER)
                .description("Total number of matches found")
                .build())
            .addTag("file")
            .addTag("search")
            .metadata(ToolMetadata.builder()
                .addCategory("file.search")
                .addKeyword("filesystem")
                .addKeyword("glob")
                .addUseCase("Search for Java source files")
                .addUseCase("Find configuration files")
                .addUseCase("Locate files by extension")
                .build())
            .build();

        // Register tool
        client.registerTool("file.search.v1", fileSearchInterface, params -> {
            return CompletableFuture.supplyAsync(() -> {
                try {
                    String query = (String) params.get("query");
                    String basePath = (String) params.getOrDefault("base_path", ".");
                    int maxResults = ((Number) params.getOrDefault("max_results", 50)).intValue();

                    List<Map<String, Object>> results = searchFiles(basePath, query, maxResults);

                    Map<String, Object> output = new HashMap<>();
                    output.put("results", results);
                    output.put("total", results.size());

                    return output;
                } catch (Exception e) {
                    throw new RuntimeException("File search failed: " + e.getMessage(), e);
                }
            });
        });

        System.out.println("File search tool registered. Press Ctrl+C to exit.");

        // Run client
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nShutting down...");
            client.stop();
        }));

        client.run();
    }

    /**
     * Search files matching the query pattern.
     */
    private static List<Map<String, Object>> searchFiles(String basePath, String query, int maxResults) throws Exception {
        Path base = Paths.get(basePath);

        if (!Files.exists(base)) {
            throw new IllegalArgumentException("Base path does not exist: " + basePath);
        }

        // Convert glob pattern to regex
        String regex = globToRegex(query);

        try (Stream<Path> paths = Files.walk(base, 10)) {
            return paths
                .filter(Files::isRegularFile)
                .filter(path -> path.getFileName().toString().matches(regex))
                .limit(maxResults)
                .map(FileSearchExample::pathToResult)
                .collect(Collectors.toList());
        }
    }

    /**
     * Convert glob pattern to regex.
     */
    private static String globToRegex(String glob) {
        StringBuilder regex = new StringBuilder();
        for (char c : glob.toCharArray()) {
            switch (c) {
                case '*':
                    regex.append(".*");
                    break;
                case '?':
                    regex.append(".");
                    break;
                case '.':
                    regex.append("\\.");
                    break;
                default:
                    regex.append(c);
            }
        }
        return regex.toString();
    }

    /**
     * Convert Path to result map.
     */
    private static Map<String, Object> pathToResult(Path path) {
        Map<String, Object> result = new HashMap<>();
        try {
            result.put("path", path.toString());
            result.put("name", path.getFileName().toString());
            result.put("size", Files.size(path));
            result.put("modified", Files.getLastModifiedTime(path).toMillis());
        } catch (Exception e) {
            result.put("error", e.getMessage());
        }
        return result;
    }
}
