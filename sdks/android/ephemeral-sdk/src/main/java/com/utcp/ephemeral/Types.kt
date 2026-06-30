package com.utcp.ephemeral

/**
 * Tool interface definition
 */
data class ToolInterface(
    val description: String,
    val inputParams: List<Param> = emptyList(),
    val outputParams: List<Param> = emptyList(),
    val examples: List<ToolExample> = emptyList(),
    val tags: List<String> = emptyList(),
    val metadata: Map<String, Any?>? = null
) {
    fun toMap(): Map<String, Any?> = mapOf(
        "description" to description,
        "input_params" to inputParams.map { it.toMap() },
        "output_params" to outputParams.map { it.toMap() },
        "examples" to examples.map { it.toMap() },
        "tags" to tags,
        "metadata" to metadata
    )
}

/**
 * Parameter definition
 */
data class Param(
    val name: String,
    val type: ParamType,
    val description: String = "",
    val required: Boolean = false,
    val default: Any? = null
) {
    fun toMap(): Map<String, Any?> = mapOf(
        "name" to name,
        "type" to type.value,
        "description" to description,
        "required" to required,
        "default" to default
    )
}

/**
 * Parameter types
 */
enum class ParamType(val value: String) {
    STRING("string"),
    INTEGER("integer"),
    NUMBER("number"),
    BOOLEAN("boolean"),
    ARRAY("array"),
    OBJECT("object"),
    NULL("null")
}

/**
 * Tool example
 */
data class ToolExample(
    val description: String,
    val input: Map<String, Any?>,
    val output: Map<String, Any?>
) {
    fun toMap(): Map<String, Any?> = mapOf(
        "description" to description,
        "input" to input,
        "output" to output
    )
}

/**
 * Transport message
 */
data class Message(
    val type: String,
    val data: Map<String, Any?>? = null
)

/**
 * Transport interface
 */
interface Transport {
    suspend fun connect()
    suspend fun send(message: Message)
    suspend fun receive(): Message?
    suspend fun close()
}

/**
 * Create transport based on configuration
 */
fun createTransport(config: ClientConfig): Transport {
    // TODO: Implement gRPC and WebSocket transports
    return StubTransport(config)
}

/**
 * Stub transport for demonstration
 */
class StubTransport(private val config: ClientConfig) : Transport {
    override suspend fun connect() {
        // TODO: Implement connection
    }

    override suspend fun send(message: Message) {
        // TODO: Implement send
    }

    override suspend fun receive(): Message? {
        // TODO: Implement receive
        kotlinx.coroutines.delay(1000)
        return null
    }

    override suspend fun close() {
        // TODO: Implement close
    }
}
