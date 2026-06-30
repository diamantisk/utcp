package com.utcp.ephemeral;

import com.google.gson.Gson;
import com.utcp.ephemeral.types.ToolInterface;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.*;

/**
 * Client for registering and managing ephemeral tools with UTCP Ephemeral Gateway.
 *
 * <p>Example usage:
 * <pre>{@code
 * ClientConfig config = ClientConfig.builder("gateway.example.com:50053")
 *     .sessionId("session_123")
 *     .jwtToken("eyJ...")
 *     .toolPrefix("server")
 *     .build();
 *
 * EphemeralClient client = new EphemeralClient(config);
 * client.connect();
 *
 * ToolInterface fileSearchInterface = ToolInterface.builder("Search server files")
 *     .addInputParam(Param.builder("query", ParamType.STRING)
 *         .description("Search query")
 *         .required(true)
 *         .build())
 *     .addOutputParam(Param.builder("results", ParamType.ARRAY)
 *         .description("Matching files")
 *         .build())
 *     .build();
 *
 * client.registerTool("file.search.v1", fileSearchInterface, params -> {
 *     String query = (String) params.get("query");
 *     // Perform search...
 *     return CompletableFuture.completedFuture(Map.of("results", results));
 * });
 *
 * client.run();
 * }</pre>
 */
public class EphemeralClient {
    private static final Logger logger = LoggerFactory.getLogger(EphemeralClient.class);
    private static final Gson gson = new Gson();

    private final ClientConfig config;
    private final Map<String, RegisteredTool> registeredTools;
    private final ExecutorService executor;
    private ManagedChannel channel;
    private ScheduledExecutorService heartbeatScheduler;
    private volatile boolean running;
    private volatile boolean connected;

    /**
     * Registered tool metadata.
     */
    private static class RegisteredTool {
        final ToolInterface toolInterface;
        final ToolHandler handler;

        RegisteredTool(ToolInterface toolInterface, ToolHandler handler) {
            this.toolInterface = toolInterface;
            this.handler = handler;
        }
    }

    /**
     * Create a new EphemeralClient with the given configuration.
     *
     * @param config Client configuration
     */
    public EphemeralClient(ClientConfig config) {
        this.config = config;
        this.registeredTools = new ConcurrentHashMap<>();
        this.executor = Executors.newCachedThreadPool();
        this.running = false;
        this.connected = false;
    }

    /**
     * Connect to the Ephemeral Gateway.
     *
     * @throws Exception if connection fails
     */
    public void connect() throws Exception {
        if (connected) {
            logger.warn("Already connected");
            return;
        }

        logger.info("Connecting to Ephemeral Gateway at {}", config.getEndpoint());

        // Build gRPC channel
        ManagedChannelBuilder<?> channelBuilder = ManagedChannelBuilder
            .forTarget(config.getEndpoint())
            .keepAliveTime(30, TimeUnit.SECONDS)
            .keepAliveTimeout(10, TimeUnit.SECONDS)
            .keepAliveWithoutCalls(true);

        if (config.isUseTls()) {
            channelBuilder.useTransportSecurity();
        } else {
            channelBuilder.usePlaintext();
        }

        this.channel = channelBuilder.build();

        // Set up authentication metadata
        Metadata metadata = new Metadata();
        if (config.getJwtToken() != null) {
            metadata.put(
                Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER),
                "Bearer " + config.getJwtToken()
            );
        }
        if (config.getApiKey() != null) {
            metadata.put(
                Metadata.Key.of("x-api-key", Metadata.ASCII_STRING_MARSHALLER),
                config.getApiKey()
            );
        }

        this.connected = true;
        logger.info("Connected to Ephemeral Gateway");

        // Start heartbeat
        startHeartbeat();
    }

    /**
     * Register a tool with the gateway.
     *
     * @param name Tool name (will be prefixed with "ephemeral.{prefix}.")
     * @param toolInterface Tool interface definition
     * @param handler Tool execution handler
     * @throws Exception if registration fails
     */
    public void registerTool(String name, ToolInterface toolInterface, ToolHandler handler) throws Exception {
        if (!connected) {
            throw new IllegalStateException("Not connected to gateway");
        }

        String fullName = buildToolName(name);
        logger.info("Registering tool: {}", fullName);

        RegisteredTool tool = new RegisteredTool(toolInterface, handler);
        registeredTools.put(fullName, tool);

        // TODO: Send RegisterTool RPC to gateway
        // This requires generated protobuf stubs from proto/utcp/ephemeral/v1/ephemeral_tools.proto

        logger.info("Tool registered: {}", fullName);
    }

    /**
     * Unregister a tool from the gateway.
     *
     * @param name Tool name
     * @throws Exception if unregistration fails
     */
    public void unregisterTool(String name) throws Exception {
        if (!connected) {
            throw new IllegalStateException("Not connected to gateway");
        }

        String fullName = buildToolName(name);
        logger.info("Unregistering tool: {}", fullName);

        registeredTools.remove(fullName);

        // TODO: Send UnregisterTool RPC to gateway

        logger.info("Tool unregistered: {}", fullName);
    }

    /**
     * Run the client event loop, processing invocations.
     * This method blocks until the client is stopped.
     */
    public void run() {
        if (!connected) {
            throw new IllegalStateException("Not connected to gateway");
        }

        running = true;
        logger.info("Client running, listening for invocations...");

        // TODO: Open bidirectional stream to receive invocations
        // Process invocations in executor pool

        while (running) {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        logger.info("Client stopped");
    }

    /**
     * Stop the client and disconnect.
     */
    public void stop() {
        logger.info("Stopping client...");
        running = false;

        if (heartbeatScheduler != null) {
            heartbeatScheduler.shutdown();
        }

        if (channel != null) {
            channel.shutdown();
            try {
                channel.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        executor.shutdown();
        connected = false;
        logger.info("Client stopped");
    }

    /**
     * Build full tool name with prefix.
     */
    private String buildToolName(String name) {
        return String.format("ephemeral.%s.%s", config.getToolPrefix(), name);
    }

    /**
     * Start heartbeat task.
     */
    private void startHeartbeat() {
        heartbeatScheduler = Executors.newSingleThreadScheduledExecutor();
        heartbeatScheduler.scheduleAtFixedRate(
            this::sendHeartbeat,
            0,
            config.getHeartbeatInterval().getSeconds(),
            TimeUnit.SECONDS
        );
    }

    /**
     * Send heartbeat to gateway.
     */
    private void sendHeartbeat() {
        try {
            logger.debug("Sending heartbeat");
            // TODO: Send Heartbeat RPC
        } catch (Exception e) {
            logger.error("Heartbeat failed", e);
        }
    }
}
