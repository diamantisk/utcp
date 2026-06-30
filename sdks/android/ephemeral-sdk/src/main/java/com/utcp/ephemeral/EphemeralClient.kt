package com.utcp.ephemeral

import android.content.Context
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import java.util.concurrent.ConcurrentHashMap

/**
 * Ephemeral Gateway client for Android
 *
 * Usage:
 * ```kotlin
 * val client = EphemeralClient.Builder(context)
 *     .endpoint("gateway.example.com:50053")
 *     .sessionId("mobile_session")
 *     .jwtToken("eyJ...")
 *     .build()
 *
 * client.connect()
 * client.registerTool("contacts.search.v1", interface) { params ->
 *     searchContacts(params["query"] as String)
 * }
 * client.run()
 * ```
 */
class EphemeralClient private constructor(
    private val context: Context,
    private val config: ClientConfig
) {
    private var transport: Transport? = null
    private val tools = ConcurrentHashMap<String, RegisteredTool>()
    private val _events = MutableSharedFlow<ClientEvent>()
    val events: SharedFlow<ClientEvent> = _events.asSharedFlow()

    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private var heartbeatJob: Job? = null
    private var receiverJob: Job? = null

    /**
     * Connect to the Ephemeral Gateway
     */
    suspend fun connect() {
        transport = createTransport(config)
        transport?.connect()

        // Send client hello
        transport?.send(Message(
            type = "client_hello",
            data = mapOf(
                "session_id" to config.sessionId,
                "tenant_id" to config.tenantId,
                "auth_token" to (config.jwtToken ?: config.apiKey)
            )
        ))

        _events.emit(ClientEvent.Connected)
    }

    /**
     * Register a tool
     */
    suspend fun registerTool(
        name: String,
        interface_: ToolInterface,
        handler: suspend (Map<String, Any?>) -> Any?
    ) {
        val fullName = buildToolName(name)

        tools[fullName] = RegisteredTool(
            name = fullName,
            interface_ = interface_,
            handler = handler
        )

        transport?.send(Message(
            type = "register_tool",
            data = mapOf(
                "tool_name" to fullName,
                "interface" to interface_.toMap()
            )
        ))

        _events.emit(ClientEvent.ToolRegistered(fullName))
    }

    /**
     * Unregister a tool
     */
    suspend fun unregisterTool(name: String) {
        val fullName = buildToolName(name)
        tools.remove(fullName)

        transport?.send(Message(
            type = "unregister_tool",
            data = mapOf("tool_name" to fullName)
        ))

        _events.emit(ClientEvent.ToolUnregistered(fullName))
    }

    /**
     * Run the client event loop
     */
    suspend fun run() {
        // Start heartbeat
        heartbeatJob = scope.launch {
            while (isActive) {
                delay(config.heartbeatInterval)
                transport?.send(Message(type = "heartbeat"))
            }
        }

        // Start receiver
        receiverJob = scope.launch {
            while (isActive) {
                try {
                    val message = transport?.receive() ?: break
                    handleMessage(message)
                } catch (e: Exception) {
                    _events.emit(ClientEvent.Error(e.message ?: "Unknown error"))
                    break
                }
            }
        }

        receiverJob?.join()
    }

    /**
     * Disconnect from the gateway
     */
    suspend fun disconnect() {
        heartbeatJob?.cancel()
        receiverJob?.cancel()
        transport?.close()
        scope.cancel()

        _events.emit(ClientEvent.Disconnected)
    }

    private suspend fun handleMessage(message: Message) {
        when (message.type) {
            "invoke_assignment" -> handleInvocation(message.data)
            "heartbeat_ack" -> { /* Acknowledged */ }
            "disconnect" -> disconnect()
        }
    }

    private fun handleInvocation(data: Map<String, Any?>) {
        scope.launch {
            val invocationId = data["invocation_id"] as String
            val toolName = data["tool_name"] as String
            val params = data["parameters"] as? Map<String, Any?> ?: emptyMap()

            val tool = tools[toolName]

            if (tool == null) {
                transport?.send(Message(
                    type = "execution_failure",
                    data = mapOf(
                        "invocation_id" to invocationId,
                        "error" to "Tool not found: $toolName"
                    )
                ))
                return@launch
            }

            try {
                // Send started
                transport?.send(Message(
                    type = "execution_started",
                    data = mapOf("invocation_id" to invocationId)
                ))

                // Execute handler
                val result = tool.handler(params)

                // Send success
                transport?.send(Message(
                    type = "execution_success",
                    data = mapOf(
                        "invocation_id" to invocationId,
                        "result" to result
                    )
                ))

                _events.emit(ClientEvent.InvocationCompleted(invocationId))

            } catch (e: Exception) {
                // Send failure
                transport?.send(Message(
                    type = "execution_failure",
                    data = mapOf(
                        "invocation_id" to invocationId,
                        "error" to (e.message ?: "Unknown error")
                    )
                ))

                _events.emit(ClientEvent.InvocationFailed(invocationId, e.message ?: "Unknown error"))
            }
        }
    }

    private fun buildToolName(name: String): String {
        return if (name.startsWith("ephemeral.")) {
            name
        } else {
            "ephemeral.${config.toolPrefix}.$name"
        }
    }

    /**
     * Builder for EphemeralClient
     */
    class Builder(private val context: Context) {
        private var endpoint: String = "127.0.0.1:50053"
        private var sessionId: String? = null
        private var tenantId: String? = null
        private var jwtToken: String? = null
        private var apiKey: String? = null
        private var useTLS: Boolean = false
        private var toolPrefix: String = "mobile"
        private var heartbeatInterval: Long = 30_000L

        fun endpoint(value: String) = apply { endpoint = value }
        fun sessionId(value: String) = apply { sessionId = value }
        fun tenantId(value: String) = apply { tenantId = value }
        fun jwtToken(value: String) = apply { jwtToken = value }
        fun apiKey(value: String) = apply { apiKey = value }
        fun useTLS(value: Boolean) = apply { useTLS = value }
        fun toolPrefix(value: String) = apply { toolPrefix = value }
        fun heartbeatInterval(millis: Long) = apply { heartbeatInterval = millis }

        fun build(): EphemeralClient {
            require(jwtToken != null || apiKey != null) {
                "Authentication required (JWT token or API key)"
            }

            require(sessionId != null || tenantId != null) {
                "Scope required (session ID or tenant ID)"
            }

            val config = ClientConfig(
                endpoint = endpoint,
                sessionId = sessionId,
                tenantId = tenantId,
                jwtToken = jwtToken,
                apiKey = apiKey,
                useTLS = useTLS,
                toolPrefix = toolPrefix,
                heartbeatInterval = heartbeatInterval
            )

            return EphemeralClient(context, config)
        }
    }
}

/**
 * Client configuration
 */
data class ClientConfig(
    val endpoint: String,
    val sessionId: String?,
    val tenantId: String?,
    val jwtToken: String?,
    val apiKey: String?,
    val useTLS: Boolean,
    val toolPrefix: String,
    val heartbeatInterval: Long
)

/**
 * Registered tool
 */
data class RegisteredTool(
    val name: String,
    val interface_: ToolInterface,
    val handler: suspend (Map<String, Any?>) -> Any?
)

/**
 * Client events
 */
sealed class ClientEvent {
    object Connected : ClientEvent()
    object Disconnected : ClientEvent()
    data class ToolRegistered(val name: String) : ClientEvent()
    data class ToolUnregistered(val name: String) : ClientEvent()
    data class InvocationCompleted(val invocationId: String) : ClientEvent()
    data class InvocationFailed(val invocationId: String, val error: String) : ClientEvent()
    data class Error(val message: String) : ClientEvent()
}
