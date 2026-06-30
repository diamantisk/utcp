import 'dart:async';
import 'package:grpc/grpc.dart';
import 'package:logger/logger.dart';

import 'client_config.dart';
import 'types/tool_interface.dart';

/// Signature for tool execution handlers.
typedef ToolHandler = Future<Map<String, Object>> Function(Map<String, Object> parameters);

/// Client for registering and managing ephemeral tools with UTCP Ephemeral Gateway.
///
/// Example usage:
/// ```dart
/// final config = ClientConfigBuilder('gateway.example.com:50053')
///   .sessionId('session_${uuid.v4()}')
///   .jwtToken(authToken)
///   .toolPrefix('mobile')
///   .build();
///
/// final client = EphemeralClient(config);
/// await client.connect();
///
/// final contactsInterface = ToolInterfaceBuilder('Search local contacts')
///   .addInputParam(ParamBuilder('query', ParamType.string)
///     .description('Search query')
///     .setRequired()
///     .build())
///   .addOutputParam(ParamBuilder('results', ParamType.array)
///     .description('Matching contacts')
///     .build())
///   .addTag('contacts')
///   .metadata(ToolMetadataBuilder()
///     .addCategory('contacts.search')
///     .addUseCase('Find contacts by name')
///     .build())
///   .build();
///
/// await client.registerTool('contacts.search.v1', contactsInterface, (params) async {
///   final query = params['query'] as String;
///   final results = await searchContacts(query);
///   return {'results': results};
/// });
///
/// await client.run();
/// ```
class EphemeralClient {
  final ClientConfig config;
  final Logger _logger;
  final Map<String, _RegisteredTool> _registeredTools = {};

  ClientChannel? _channel;
  Timer? _heartbeatTimer;
  bool _connected = false;
  bool _running = false;

  EphemeralClient(this.config, {Logger? logger})
      : _logger = logger ?? Logger();

  /// Connect to the Ephemeral Gateway.
  Future<void> connect() async {
    if (_connected) {
      _logger.w('Already connected');
      return;
    }

    _logger.i('Connecting to Ephemeral Gateway at ${config.endpoint}');

    // Create gRPC channel
    final options = ChannelOptions(
      credentials: config.useTls
          ? const ChannelCredentials.secure()
          : const ChannelCredentials.insecure(),
      connectionTimeout: const Duration(seconds: 10),
    );

    final parts = config.endpoint.split(':');
    final host = parts[0];
    final port = parts.length > 1 ? int.parse(parts[1]) : 50053;

    _channel = ClientChannel(
      host,
      port: port,
      options: options,
    );

    // TODO: Initialize gRPC client stub from generated protobuf code
    // This requires generated code from proto/utcp/ephemeral/v1/ephemeral_tools.proto

    _connected = true;
    _logger.i('Connected to Ephemeral Gateway');

    // Start heartbeat
    _startHeartbeat();
  }

  /// Register a tool with the gateway.
  ///
  /// [name] Tool name (will be prefixed with "ephemeral.{prefix}.")
  /// [toolInterface] Tool interface definition
  /// [handler] Tool execution handler
  Future<void> registerTool(
    String name,
    ToolInterface toolInterface,
    ToolHandler handler,
  ) async {
    if (!_connected) {
      throw StateError('Not connected to gateway');
    }

    final fullName = _buildToolName(name);
    _logger.i('Registering tool: $fullName');

    _registeredTools[fullName] = _RegisteredTool(
      toolInterface: toolInterface,
      handler: handler,
    );

    // TODO: Send RegisterTool RPC to gateway

    _logger.i('Tool registered: $fullName');
  }

  /// Unregister a tool from the gateway.
  Future<void> unregisterTool(String name) async {
    if (!_connected) {
      throw StateError('Not connected to gateway');
    }

    final fullName = _buildToolName(name);
    _logger.i('Unregistering tool: $fullName');

    _registeredTools.remove(fullName);

    // TODO: Send UnregisterTool RPC to gateway

    _logger.i('Tool unregistered: $fullName');
  }

  /// Run the client event loop, processing invocations.
  /// This method runs until [stop] is called.
  Future<void> run() async {
    if (!_connected) {
      throw StateError('Not connected to gateway');
    }

    _running = true;
    _logger.i('Client running, listening for invocations...');

    try {
      // TODO: Open bidirectional stream to receive invocations
      // Process invocations as they arrive

      while (_running) {
        await Future.delayed(const Duration(milliseconds: 100));
      }
    } finally {
      _logger.i('Client stopped');
    }
  }

  /// Stop the client.
  void stop() {
    _logger.i('Stopping client...');
    _running = false;
    _heartbeatTimer?.cancel();
  }

  /// Disconnect from the gateway and cleanup resources.
  Future<void> disconnect() async {
    stop();

    if (_channel != null) {
      await _channel!.shutdown();
      _channel = null;
    }

    _connected = false;
    _logger.i('Disconnected from Ephemeral Gateway');
  }

  /// Build full tool name with prefix.
  String _buildToolName(String name) {
    return 'ephemeral.${config.toolPrefix}.$name';
  }

  /// Start heartbeat timer.
  void _startHeartbeat() {
    _heartbeatTimer = Timer.periodic(
      config.heartbeatInterval,
      (_) => _sendHeartbeat(),
    );
  }

  /// Send heartbeat to gateway.
  Future<void> _sendHeartbeat() async {
    try {
      _logger.d('Sending heartbeat');
      // TODO: Send Heartbeat RPC
    } catch (e) {
      _logger.e('Heartbeat failed', error: e);
    }
  }
}

/// Registered tool metadata.
class _RegisteredTool {
  final ToolInterface toolInterface;
  final ToolHandler handler;

  _RegisteredTool({
    required this.toolInterface,
    required this.handler,
  });
}
