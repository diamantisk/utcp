/// Configuration for EphemeralClient connection.
class ClientConfig {
  final String endpoint;
  final String? sessionId;
  final String? tenantId;
  final String? jwtToken;
  final String? apiKey;
  final String toolPrefix;
  final Duration heartbeatInterval;
  final Duration reconnectDelay;
  final int maxReconnectAttempts;
  final bool useTls;

  ClientConfig._({
    required this.endpoint,
    this.sessionId,
    this.tenantId,
    this.jwtToken,
    this.apiKey,
    this.toolPrefix = 'mobile',
    this.heartbeatInterval = const Duration(seconds: 30),
    this.reconnectDelay = const Duration(seconds: 5),
    this.maxReconnectAttempts = 5,
    this.useTls = false,
  });

  void validate() {
    if (jwtToken == null && apiKey == null) {
      throw ArgumentError('Either jwtToken or apiKey must be provided');
    }
    if (sessionId == null && tenantId == null) {
      throw ArgumentError('Either sessionId or tenantId must be provided');
    }
  }
}

/// Builder for ClientConfig.
class ClientConfigBuilder {
  final String _endpoint;
  String? _sessionId;
  String? _tenantId;
  String? _jwtToken;
  String? _apiKey;
  String _toolPrefix = 'mobile';
  Duration _heartbeatInterval = const Duration(seconds: 30);
  Duration _reconnectDelay = const Duration(seconds: 5);
  int _maxReconnectAttempts = 5;
  bool _useTls = false;

  ClientConfigBuilder(this._endpoint);

  /// Set session ID for session-scoped tools (temporary, cleaned on disconnect).
  ClientConfigBuilder sessionId(String sessionId) {
    _sessionId = sessionId;
    return this;
  }

  /// Set tenant ID for tenant-scoped tools (persistent across reconnects).
  ClientConfigBuilder tenantId(String tenantId) {
    _tenantId = tenantId;
    return this;
  }

  /// Set JWT token for authentication (session-based auth).
  ClientConfigBuilder jwtToken(String jwtToken) {
    _jwtToken = jwtToken;
    return this;
  }

  /// Set API key for authentication (tenant-based auth).
  ClientConfigBuilder apiKey(String apiKey) {
    _apiKey = apiKey;
    return this;
  }

  /// Set tool name prefix (default: "mobile").
  /// Tools will be registered as "ephemeral.{prefix}.{name}".
  ClientConfigBuilder toolPrefix(String toolPrefix) {
    _toolPrefix = toolPrefix;
    return this;
  }

  /// Set heartbeat interval (default: 30s).
  ClientConfigBuilder heartbeatInterval(Duration interval) {
    _heartbeatInterval = interval;
    return this;
  }

  /// Set reconnect delay (default: 5s).
  ClientConfigBuilder reconnectDelay(Duration delay) {
    _reconnectDelay = delay;
    return this;
  }

  /// Set max reconnect attempts (default: 5).
  ClientConfigBuilder maxReconnectAttempts(int attempts) {
    _maxReconnectAttempts = attempts;
    return this;
  }

  /// Enable TLS for gRPC connection (default: false).
  ClientConfigBuilder useTls([bool useTls = true]) {
    _useTls = useTls;
    return this;
  }

  ClientConfig build() {
    final config = ClientConfig._(
      endpoint: _endpoint,
      sessionId: _sessionId,
      tenantId: _tenantId,
      jwtToken: _jwtToken,
      apiKey: _apiKey,
      toolPrefix: _toolPrefix,
      heartbeatInterval: _heartbeatInterval,
      reconnectDelay: _reconnectDelay,
      maxReconnectAttempts: _maxReconnectAttempts,
      useTls: _useTls,
    );
    config.validate();
    return config;
  }
}
