import Foundation

/// Tool interface definition
public struct ToolInterface {
    public let description: String
    public let inputParams: [Param]
    public let outputParams: [Param]
    public let examples: [ToolExample]
    public let tags: [String]
    public let metadata: [String: Any]?

    public init(
        description: String,
        inputParams: [Param] = [],
        outputParams: [Param] = [],
        examples: [ToolExample] = [],
        tags: [String] = [],
        metadata: [String: Any]? = nil
    ) {
        self.description = description
        self.inputParams = inputParams
        self.outputParams = outputParams
        self.examples = examples
        self.tags = tags
        self.metadata = metadata
    }

    func toDictionary() -> [String: Any] {
        [
            "description": description,
            "input_params": inputParams.map { $0.toDictionary() },
            "output_params": outputParams.map { $0.toDictionary() },
            "examples": examples.map { $0.toDictionary() },
            "tags": tags,
            "metadata": metadata as Any
        ]
    }
}

/// Parameter definition
public struct Param {
    public let name: String
    public let type: ParamType
    public let description: String
    public let required: Bool
    public let defaultValue: Any?

    public init(
        name: String,
        type: ParamType,
        description: String = "",
        required: Bool = false,
        defaultValue: Any? = nil
    ) {
        self.name = name
        self.type = type
        self.description = description
        self.required = required
        self.defaultValue = defaultValue
    }

    func toDictionary() -> [String: Any] {
        var dict: [String: Any] = [
            "name": name,
            "type": type.rawValue,
            "description": description,
            "required": required
        ]

        if let defaultValue = defaultValue {
            dict["default"] = defaultValue
        }

        return dict
    }
}

/// Parameter types
public enum ParamType: String {
    case string
    case integer
    case number
    case boolean
    case array
    case object
    case null
}

/// Tool example
public struct ToolExample {
    public let description: String
    public let input: [String: Any]
    public let output: [String: Any]

    public init(description: String, input: [String: Any], output: [String: Any]) {
        self.description = description
        self.input = input
        self.output = output
    }

    func toDictionary() -> [String: Any] {
        [
            "description": description,
            "input": input,
            "output": output
        ]
    }
}

/// Transport message
struct Message {
    let type: String
    let data: [String: Any]?

    init(type: String, data: [String: Any]? = nil) {
        self.type = type
        self.data = data
    }
}

/// Transport protocol
@available(iOS 15.0, macOS 12.0, *)
protocol Transport {
    func connect() async throws
    func send(_ message: Message) async throws
    func receive() async throws -> Message?
    func close() async
}

/// Create transport based on configuration
@available(iOS 15.0, macOS 12.0, *)
func createTransport(config: ClientConfig) async throws -> Transport {
    // TODO: Implement gRPC and WebSocket transports
    return StubTransport(config: config)
}

/// Stub transport for demonstration
@available(iOS 15.0, macOS 12.0, *)
class StubTransport: Transport {
    let config: ClientConfig

    init(config: ClientConfig) {
        self.config = config
    }

    func connect() async throws {
        // TODO: Implement connection
    }

    func send(_ message: Message) async throws {
        // TODO: Implement send
    }

    func receive() async throws -> Message? {
        // TODO: Implement receive
        try await Task.sleep(nanoseconds: 1_000_000_000)
        return nil
    }

    func close() async {
        // TODO: Implement close
    }
}

/// Ephemeral SDK errors
public enum EphemeralError: Error {
    case connectionError(String)
    case authenticationError(String)
    case toolRegistrationError(String)
    case invocationError(String)
    case configError(String)
}
