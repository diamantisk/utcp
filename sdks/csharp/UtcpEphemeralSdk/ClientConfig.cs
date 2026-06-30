namespace UtcpEphemeralSdk;

/// <summary>
/// Configuration for EphemeralClient connection.
/// </summary>
public class ClientConfig
{
    public string Endpoint { get; }
    public string? SessionId { get; set; }
    public string? TenantId { get; set; }
    public string? JwtToken { get; set; }
    public string? ApiKey { get; set; }
    public string ToolPrefix { get; set; } = "local";
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan ReconnectDelay { get; set; } = TimeSpan.FromSeconds(5);
    public int MaxReconnectAttempts { get; set; } = 5;
    public bool UseTls { get; set; }

    private ClientConfig(string endpoint)
    {
        Endpoint = endpoint;
    }

    public static ClientConfigBuilder Builder(string endpoint) => new ClientConfigBuilder(endpoint);

    public void Validate()
    {
        if (string.IsNullOrEmpty(JwtToken) && string.IsNullOrEmpty(ApiKey))
        {
            throw new InvalidOperationException("Either JwtToken or ApiKey must be provided");
        }

        if (string.IsNullOrEmpty(SessionId) && string.IsNullOrEmpty(TenantId))
        {
            throw new InvalidOperationException("Either SessionId or TenantId must be provided");
        }
    }
}

public class ClientConfigBuilder
{
    private readonly ClientConfig _config;

    public ClientConfigBuilder(string endpoint)
    {
        _config = new ClientConfig(endpoint);
    }

    /// <summary>
    /// Set session ID for session-scoped tools (temporary, cleaned on disconnect).
    /// </summary>
    public ClientConfigBuilder SessionId(string sessionId)
    {
        _config.SessionId = sessionId;
        return this;
    }

    /// <summary>
    /// Set tenant ID for tenant-scoped tools (persistent across reconnects).
    /// </summary>
    public ClientConfigBuilder TenantId(string tenantId)
    {
        _config.TenantId = tenantId;
        return this;
    }

    /// <summary>
    /// Set JWT token for authentication (session-based auth).
    /// </summary>
    public ClientConfigBuilder JwtToken(string jwtToken)
    {
        _config.JwtToken = jwtToken;
        return this;
    }

    /// <summary>
    /// Set API key for authentication (tenant-based auth).
    /// </summary>
    public ClientConfigBuilder ApiKey(string apiKey)
    {
        _config.ApiKey = apiKey;
        return this;
    }

    /// <summary>
    /// Set tool name prefix (default: "local").
    /// Tools will be registered as "ephemeral.{prefix}.{name}".
    /// </summary>
    public ClientConfigBuilder ToolPrefix(string toolPrefix)
    {
        _config.ToolPrefix = toolPrefix;
        return this;
    }

    /// <summary>
    /// Set heartbeat interval (default: 30s).
    /// </summary>
    public ClientConfigBuilder HeartbeatInterval(TimeSpan interval)
    {
        _config.HeartbeatInterval = interval;
        return this;
    }

    /// <summary>
    /// Set reconnect delay (default: 5s).
    /// </summary>
    public ClientConfigBuilder ReconnectDelay(TimeSpan delay)
    {
        _config.ReconnectDelay = delay;
        return this;
    }

    /// <summary>
    /// Set max reconnect attempts (default: 5).
    /// </summary>
    public ClientConfigBuilder MaxReconnectAttempts(int attempts)
    {
        _config.MaxReconnectAttempts = attempts;
        return this;
    }

    /// <summary>
    /// Enable TLS for gRPC connection (default: false).
    /// </summary>
    public ClientConfigBuilder UseTls(bool useTls = true)
    {
        _config.UseTls = useTls;
        return this;
    }

    public ClientConfig Build()
    {
        _config.Validate();
        return _config;
    }
}
