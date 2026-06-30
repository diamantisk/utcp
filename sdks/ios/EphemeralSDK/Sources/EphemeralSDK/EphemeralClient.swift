import Foundation

/// Ephemeral Gateway client for iOS/macOS
///
/// Usage:
/// ```swift
/// let client = EphemeralClient(
///     endpoint: "gateway.example.com:50053",
///     sessionId: "ios_session",
///     jwtToken: "eyJ..."
/// )
///
/// try await client.connect()
///
/// try await client.registerTool(
///     "contacts.search.v1",
///     interface: contactsInterface
/// ) { params in
///     try await searchContacts(params["query"] as! String)
/// }
///
/// try await client.run()
/// ```
@available(iOS 15.0, macOS 12.0, *)
public actor EphemeralClient {
    private let config: ClientConfig
    private var transport: Transport?
    private var tools: [String: RegisteredTool] = [:]
    private var isRunning = false

    public init(
        endpoint: String,
        sessionId: String? = nil,
        tenantId: String? = nil,
        jwtToken: String? = nil,
        apiKey: String? = nil,
        useTLS: Bool = false,
        toolPrefix: String = "mobile"
    ) {
        self.config = ClientConfig(
            endpoint: endpoint,
            sessionId: sessionId,
            tenantId: tenantId,
            jwtToken: jwtToken,
            apiKey: apiKey,
            useTLS: useTLS,
            toolPrefix: toolPrefix
        )
    }

    /// Connect to the Ephemeral Gateway
    public func connect() async throws {
        transport = try await createTransport(config: config)
        try await transport?.connect()

        // Send client hello
        try await transport?.send(Message(
            type: "client_hello",
            data: [
                "session_id": config.sessionId as Any,
                "tenant_id": config.tenantId as Any,
                "auth_token": (config.jwtToken ?? config.apiKey) as Any
            ]
        ))

        print("✓ Connected to Ephemeral Gateway")
    }

    /// Register a tool
    public func registerTool(
        _ name: String,
        interface toolInterface: ToolInterface,
        handler: @escaping ([String: Any]) async throws -> Any
    ) async throws {
        let fullName = buildToolName(name)

        tools[fullName] = RegisteredTool(
            name: fullName,
            interface: toolInterface,
            handler: handler
        )

        try await transport?.send(Message(
            type: "register_tool",
            data: [
                "tool_name": fullName,
                "interface": toolInterface.toDictionary()
            ]
        ))

        print("✓ Tool registered: \(fullName)")
    }

    /// Unregister a tool
    public func unregisterTool(_ name: String) async throws {
        let fullName = buildToolName(name)
        tools.removeValue(forKey: fullName)

        try await transport?.send(Message(
            type: "unregister_tool",
            data: ["tool_name": fullName]
        ))

        print("✓ Tool unregistered: \(fullName)")
    }

    /// Run the client event loop
    public func run() async throws {
        isRunning = true

        // Start heartbeat task
        Task {
            await heartbeatLoop()
        }

        // Receive messages
        while isRunning {
            if let message = try await transport?.receive() {
                try await handleMessage(message)
            }
        }
    }

    /// Disconnect from the gateway
    public func disconnect() async {
        isRunning = false
        await transport?.close()
        print("✓ Disconnected from Ephemeral Gateway")
    }

    // MARK: - Private Methods

    private func handleMessage(_ message: Message) async throws {
        switch message.type {
        case "invoke_assignment":
            if let data = message.data {
                try await handleInvocation(data)
            }

        case "heartbeat_ack":
            break // Acknowledged

        case "disconnect":
            await disconnect()

        default:
            break
        }
    }

    private func handleInvocation(_ data: [String: Any]) async throws {
        guard let invocationId = data["invocation_id"] as? String,
              let toolName = data["tool_name"] as? String,
              let params = data["parameters"] as? [String: Any] else {
            return
        }

        guard let tool = tools[toolName] else {
            try await transport?.send(Message(
                type: "execution_failure",
                data: [
                    "invocation_id": invocationId,
                    "error": "Tool not found: \(toolName)"
                ]
            ))
            return
        }

        do {
            // Send started
            try await transport?.send(Message(
                type: "execution_started",
                data: ["invocation_id": invocationId]
            ))

            // Execute handler
            let result = try await tool.handler(params)

            // Send success
            try await transport?.send(Message(
                type: "execution_success",
                data: [
                    "invocation_id": invocationId,
                    "result": result
                ]
            ))

        } catch {
            // Send failure
            try await transport?.send(Message(
                type: "execution_failure",
                data: [
                    "invocation_id": invocationId,
                    "error": error.localizedDescription
                ]
            ))
        }
    }

    private func heartbeatLoop() async {
        while isRunning {
            try? await Task.sleep(nanoseconds: 30_000_000_000) // 30 seconds

            if isRunning {
                try? await transport?.send(Message(type: "heartbeat"))
            }
        }
    }

    private func buildToolName(_ name: String) -> String {
        if name.hasPrefix("ephemeral.") {
            return name
        }

        return "ephemeral.\(config.toolPrefix).\(name)"
    }
}

// MARK: - Supporting Types

@available(iOS 15.0, macOS 12.0, *)
struct RegisteredTool {
    let name: String
    let interface: ToolInterface
    let handler: ([String: Any]) async throws -> Any
}

struct ClientConfig {
    let endpoint: String
    let sessionId: String?
    let tenantId: String?
    let jwtToken: String?
    let apiKey: String?
    let useTLS: Bool
    let toolPrefix: String
}
