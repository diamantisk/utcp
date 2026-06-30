using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using UtcpEphemeralSdk.Types;

namespace UtcpEphemeralSdk;

/// <summary>
/// Delegate for tool execution handlers.
/// </summary>
public delegate Task<Dictionary<string, object>> ToolHandler(Dictionary<string, object> parameters);

/// <summary>
/// Client for registering and managing ephemeral tools with UTCP Ephemeral Gateway.
/// </summary>
/// <example>
/// <code>
/// var config = ClientConfig.Builder("gateway.example.com:50053")
///     .SessionId("session_123")
///     .JwtToken("eyJ...")
///     .ToolPrefix("desktop")
///     .Build();
///
/// using var client = new EphemeralClient(config);
/// await client.ConnectAsync();
///
/// var fileSearchInterface = ToolInterface.Builder("Search local files")
///     .AddInputParam(Param.Builder("query", ParamType.String)
///         .Description("Search query")
///         .Required(true)
///         .Build())
///     .AddOutputParam(Param.Builder("results", ParamType.Array)
///         .Description("Matching files")
///         .Build())
///     .Build();
///
/// await client.RegisterToolAsync("file.search.v1", fileSearchInterface, async (params) =>
/// {
///     var query = (string)params["query"];
///     var results = await SearchFilesAsync(query);
///     return new Dictionary&lt;string, object&gt; { ["results"] = results };
/// });
///
/// await client.RunAsync();
/// </code>
/// </example>
public class EphemeralClient : IDisposable
{
    private readonly ClientConfig _config;
    private readonly ILogger _logger;
    private readonly Dictionary<string, RegisteredTool> _registeredTools = new();
    private readonly CancellationTokenSource _cancellationTokenSource = new();

    private GrpcChannel? _channel;
    private Timer? _heartbeatTimer;
    private bool _connected;
    private bool _disposed;

    private record RegisteredTool(ToolInterface Interface, ToolHandler Handler);

    /// <summary>
    /// Create a new EphemeralClient with the given configuration.
    /// </summary>
    public EphemeralClient(ClientConfig config, ILogger? logger = null)
    {
        _config = config ?? throw new ArgumentNullException(nameof(config));
        _logger = logger ?? NullLogger.Instance;
    }

    /// <summary>
    /// Connect to the Ephemeral Gateway.
    /// </summary>
    public async Task ConnectAsync(CancellationToken cancellationToken = default)
    {
        if (_connected)
        {
            _logger.LogWarning("Already connected");
            return;
        }

        _logger.LogInformation("Connecting to Ephemeral Gateway at {Endpoint}", _config.Endpoint);

        // Create gRPC channel
        var channelOptions = new GrpcChannelOptions
        {
            HttpHandler = new SocketsHttpHandler
            {
                PooledConnectionIdleTimeout = Timeout.InfiniteTimeSpan,
                KeepAlivePingDelay = TimeSpan.FromSeconds(30),
                KeepAlivePingTimeout = TimeSpan.FromSeconds(10),
                EnableMultipleHttp2Connections = true
            }
        };

        var address = _config.UseTls
            ? $"https://{_config.Endpoint}"
            : $"http://{_config.Endpoint}";

        _channel = GrpcChannel.ForAddress(address, channelOptions);

        // TODO: Initialize gRPC client stub from generated protobuf code
        // This requires generated code from proto/utcp/ephemeral/v1/ephemeral_tools.proto

        _connected = true;
        _logger.LogInformation("Connected to Ephemeral Gateway");

        // Start heartbeat
        StartHeartbeat();

        await Task.CompletedTask;
    }

    /// <summary>
    /// Register a tool with the gateway.
    /// </summary>
    /// <param name="name">Tool name (will be prefixed with "ephemeral.{prefix}.")</param>
    /// <param name="toolInterface">Tool interface definition</param>
    /// <param name="handler">Tool execution handler</param>
    public async Task RegisterToolAsync(
        string name,
        ToolInterface toolInterface,
        ToolHandler handler,
        CancellationToken cancellationToken = default)
    {
        if (!_connected)
        {
            throw new InvalidOperationException("Not connected to gateway");
        }

        var fullName = BuildToolName(name);
        _logger.LogInformation("Registering tool: {ToolName}", fullName);

        _registeredTools[fullName] = new RegisteredTool(toolInterface, handler);

        // TODO: Send RegisterTool RPC to gateway

        _logger.LogInformation("Tool registered: {ToolName}", fullName);

        await Task.CompletedTask;
    }

    /// <summary>
    /// Unregister a tool from the gateway.
    /// </summary>
    public async Task UnregisterToolAsync(string name, CancellationToken cancellationToken = default)
    {
        if (!_connected)
        {
            throw new InvalidOperationException("Not connected to gateway");
        }

        var fullName = BuildToolName(name);
        _logger.LogInformation("Unregistering tool: {ToolName}", fullName);

        _registeredTools.Remove(fullName);

        // TODO: Send UnregisterTool RPC to gateway

        _logger.LogInformation("Tool unregistered: {ToolName}", fullName);

        await Task.CompletedTask;
    }

    /// <summary>
    /// Run the client event loop, processing invocations.
    /// This method runs until cancellation is requested.
    /// </summary>
    public async Task RunAsync(CancellationToken cancellationToken = default)
    {
        if (!_connected)
        {
            throw new InvalidOperationException("Not connected to gateway");
        }

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            _cancellationTokenSource.Token);

        _logger.LogInformation("Client running, listening for invocations...");

        try
        {
            // TODO: Open bidirectional stream to receive invocations
            // Process invocations as they arrive

            await Task.Delay(Timeout.Infinite, linkedCts.Token);
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Client stopped");
        }
    }

    /// <summary>
    /// Stop the client.
    /// </summary>
    public void Stop()
    {
        _logger.LogInformation("Stopping client...");
        _cancellationTokenSource.Cancel();
    }

    /// <summary>
    /// Build full tool name with prefix.
    /// </summary>
    private string BuildToolName(string name)
    {
        return $"ephemeral.{_config.ToolPrefix}.{name}";
    }

    /// <summary>
    /// Start heartbeat timer.
    /// </summary>
    private void StartHeartbeat()
    {
        _heartbeatTimer = new Timer(
            async _ => await SendHeartbeatAsync(),
            null,
            TimeSpan.Zero,
            _config.HeartbeatInterval);
    }

    /// <summary>
    /// Send heartbeat to gateway.
    /// </summary>
    private async Task SendHeartbeatAsync()
    {
        try
        {
            _logger.LogDebug("Sending heartbeat");
            // TODO: Send Heartbeat RPC
            await Task.CompletedTask;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Heartbeat failed");
        }
    }

    public void Dispose()
    {
        if (_disposed) return;

        _heartbeatTimer?.Dispose();
        _cancellationTokenSource.Cancel();
        _cancellationTokenSource.Dispose();
        _channel?.Dispose();

        _disposed = true;
        GC.SuppressFinalize(this);
    }
}
