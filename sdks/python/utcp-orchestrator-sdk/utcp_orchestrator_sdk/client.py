"""WebSocket-based Orchestrator client with streaming support."""

import asyncio
import json
import logging
import uuid
from typing import Any, Callable, Dict, List, Optional

import websockets
from websockets.client import WebSocketClientProtocol

from .types import (
    ChatMessage,
    ChatResponse,
    ChatStreamCallback,
    ChatStreamChunk,
    ConnectionEvent,
    EventCallback,
    FlowExecuteRequest,
    FlowExecuteResponse,
    MessageType,
    OrchestratorConfig,
    ToolCall,
)

logger = logging.getLogger(__name__)


class OrchestratorClient:
    """WebSocket client for UTCP Flow Orchestrator."""

    def __init__(self, config: OrchestratorConfig):
        """
        Initialize the Orchestrator client.

        Args:
            config: Client configuration
        """
        self.config = config
        self.ws: Optional[WebSocketClientProtocol] = None
        self.connected = False
        self.reconnect_attempts = 0
        self.pending_requests: Dict[str, asyncio.Future] = {}
        self.event_handlers: Dict[str, List[EventCallback]] = {}
        self.heartbeat_task: Optional[asyncio.Task] = None
        self.receive_task: Optional[asyncio.Task] = None

    async def connect(self) -> None:
        """Establish WebSocket connection to orchestrator."""
        try:
            logger.info(f"Connecting to {self.config.websocket_url}")
            self.ws = await websockets.connect(self.config.websocket_url)
            self.connected = True
            self.reconnect_attempts = 0
            self._emit(ConnectionEvent.CONNECTED, {})

            # Start background tasks
            self.heartbeat_task = asyncio.create_task(self._heartbeat_loop())
            self.receive_task = asyncio.create_task(self._receive_loop())

            logger.info("Connected to orchestrator")
        except Exception as e:
            logger.error(f"Connection failed: {e}")
            self._emit(ConnectionEvent.ERROR, {"error": str(e)})
            if self.config.auto_reconnect:
                await self._reconnect()
            else:
                raise

    async def disconnect(self) -> None:
        """Close the WebSocket connection."""
        self.connected = False

        # Cancel background tasks
        if self.heartbeat_task:
            self.heartbeat_task.cancel()
        if self.receive_task:
            self.receive_task.cancel()

        # Close WebSocket
        if self.ws:
            await self.ws.close()

        self._emit(ConnectionEvent.DISCONNECTED, {})
        logger.info("Disconnected from orchestrator")

    async def chat(
        self,
        message: str,
        history: Optional[List[ChatMessage]] = None,
    ) -> ChatResponse:
        """
        Send a chat message and wait for response.

        Args:
            message: User message
            history: Optional conversation history

        Returns:
            Chat response from assistant

        Raises:
            RuntimeError: If not connected
            TimeoutError: If request times out
        """
        if not self.connected or not self.ws:
            raise RuntimeError("Not connected to orchestrator")

        request_id = str(uuid.uuid4())
        payload = {
            "type": MessageType.CHAT,
            "requestId": request_id,
            "message": message,
            "history": [msg.dict() for msg in (history or [])],
            "sessionId": self.config.session_id,
            "tenantId": self.config.tenant_id,
        }

        # Create future for response
        future: asyncio.Future[ChatResponse] = asyncio.Future()
        self.pending_requests[request_id] = future

        # Send request
        await self.ws.send(json.dumps(payload))

        # Wait for response (with timeout)
        try:
            response = await asyncio.wait_for(future, timeout=30.0)
            return response
        finally:
            self.pending_requests.pop(request_id, None)

    async def chat_stream(
        self,
        message: str,
        callback: ChatStreamCallback,
        history: Optional[List[ChatMessage]] = None,
    ) -> None:
        """
        Send a chat message with streaming response.

        Args:
            message: User message
            callback: Callback function for stream chunks
            history: Optional conversation history

        Raises:
            RuntimeError: If not connected
        """
        if not self.connected or not self.ws:
            raise RuntimeError("Not connected to orchestrator")

        request_id = str(uuid.uuid4())
        payload = {
            "type": MessageType.CHAT,
            "requestId": request_id,
            "message": message,
            "history": [msg.dict() for msg in (history or [])],
            "sessionId": self.config.session_id,
            "tenantId": self.config.tenant_id,
            "stream": True,
        }

        # Store callback for this request
        self.pending_requests[request_id] = callback  # type: ignore

        # Send request
        await self.ws.send(json.dumps(payload))

    async def execute_flow(self, request: FlowExecuteRequest) -> FlowExecuteResponse:
        """
        Execute a Rhai workflow.

        Args:
            request: Flow execution request

        Returns:
            Flow execution result

        Raises:
            RuntimeError: If not connected
            TimeoutError: If request times out
        """
        if not self.connected or not self.ws:
            raise RuntimeError("Not connected to orchestrator")

        request_id = str(uuid.uuid4())
        payload = {
            "type": MessageType.EXECUTE_FLOW,
            "requestId": request_id,
            "flowName": request.flow_name,
            "params": request.params,
            "context": request.context or {},
            "sessionId": self.config.session_id,
            "tenantId": self.config.tenant_id,
        }

        # Create future for response
        future: asyncio.Future[FlowExecuteResponse] = asyncio.Future()
        self.pending_requests[request_id] = future

        # Send request
        await self.ws.send(json.dumps(payload))

        # Wait for response (with timeout)
        try:
            response = await asyncio.wait_for(future, timeout=60.0)
            return response
        finally:
            self.pending_requests.pop(request_id, None)

    def on(self, event: str, callback: EventCallback) -> None:
        """
        Register an event handler.

        Args:
            event: Event name (e.g., 'connected', 'disconnected', 'error')
            callback: Callback function
        """
        if event not in self.event_handlers:
            self.event_handlers[event] = []
        self.event_handlers[event].append(callback)

    def off(self, event: str, callback: Optional[EventCallback] = None) -> None:
        """
        Unregister an event handler.

        Args:
            event: Event name
            callback: Callback to remove (or None to remove all)
        """
        if event not in self.event_handlers:
            return
        if callback is None:
            self.event_handlers[event] = []
        else:
            self.event_handlers[event] = [
                cb for cb in self.event_handlers[event] if cb != callback
            ]

    def _emit(self, event: str, data: Any) -> None:
        """Emit an event to all registered handlers."""
        if event in self.event_handlers:
            for callback in self.event_handlers[event]:
                try:
                    callback(data)
                except Exception as e:
                    logger.error(f"Error in event handler for {event}: {e}")

    async def _receive_loop(self) -> None:
        """Background task to receive and process WebSocket messages."""
        try:
            async for message in self.ws:  # type: ignore
                try:
                    data = json.loads(message)
                    await self._handle_message(data)
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse message: {e}")
        except websockets.exceptions.ConnectionClosed:
            logger.warning("WebSocket connection closed")
            self.connected = False
            self._emit(ConnectionEvent.DISCONNECTED, {})
            if self.config.auto_reconnect:
                await self._reconnect()
        except Exception as e:
            logger.error(f"Error in receive loop: {e}")
            self._emit(ConnectionEvent.ERROR, {"error": str(e)})

    async def _handle_message(self, data: Dict[str, Any]) -> None:
        """Handle incoming WebSocket message."""
        msg_type = data.get("type")
        request_id = data.get("requestId")

        if msg_type == MessageType.PONG:
            # Heartbeat response
            return

        if msg_type == MessageType.CHAT_RESPONSE and request_id:
            # Full chat response
            if request_id in self.pending_requests:
                future_or_callback = self.pending_requests[request_id]
                if isinstance(future_or_callback, asyncio.Future):
                    response = ChatResponse(
                        message=ChatMessage(**data["message"]),
                        tools_used=data.get("toolsUsed", []),
                        metadata=data.get("metadata"),
                    )
                    future_or_callback.set_result(response)

        elif msg_type == MessageType.CHAT_PARTIAL and request_id:
            # Streaming content chunk
            if request_id in self.pending_requests:
                callback = self.pending_requests[request_id]
                if callable(callback):
                    chunk = ChatStreamChunk(type="content", content=data.get("content", ""))
                    callback(chunk)
            self._emit(ConnectionEvent.CHAT_PARTIAL, data)

        elif msg_type == MessageType.CHAT_TOOL_CALL and request_id:
            # Tool call notification
            if request_id in self.pending_requests:
                callback = self.pending_requests[request_id]
                if callable(callback):
                    tool_call = ToolCall(**data["toolCall"])
                    chunk = ChatStreamChunk(type="tool_call", tool_call=tool_call)
                    callback(chunk)
            self._emit(ConnectionEvent.CHAT_TOOL_CALL, data)

        elif msg_type == MessageType.FLOW_RESPONSE and request_id:
            # Flow execution response
            if request_id in self.pending_requests:
                future = self.pending_requests[request_id]
                if isinstance(future, asyncio.Future):
                    response = FlowExecuteResponse(
                        result=data["result"],
                        execution_time_ms=data["executionTimeMs"],
                        metadata=data.get("metadata"),
                    )
                    future.set_result(response)

        elif msg_type == MessageType.ERROR:
            # Error response
            error = data.get("error", "Unknown error")
            if request_id and request_id in self.pending_requests:
                future_or_callback = self.pending_requests[request_id]
                if isinstance(future_or_callback, asyncio.Future):
                    future_or_callback.set_exception(RuntimeError(error))
                elif callable(future_or_callback):
                    chunk = ChatStreamChunk(type="error", error=error)
                    future_or_callback(chunk)
            self._emit(ConnectionEvent.ERROR, {"error": error})

    async def _heartbeat_loop(self) -> None:
        """Background task to send periodic heartbeats."""
        interval = self.config.heartbeat_interval / 1000.0  # Convert to seconds
        while self.connected:
            try:
                await asyncio.sleep(interval)
                if self.ws and self.connected:
                    await self.ws.send(json.dumps({"type": MessageType.PING}))
            except Exception as e:
                logger.error(f"Heartbeat error: {e}")

    async def _reconnect(self) -> None:
        """Attempt to reconnect with exponential backoff."""
        if self.reconnect_attempts >= self.config.max_reconnect_attempts:
            logger.error("Max reconnection attempts reached")
            return

        self.reconnect_attempts += 1
        delay = min(self.config.reconnect_delay * (2 ** (self.reconnect_attempts - 1)), 30000) / 1000.0

        self._emit(
            ConnectionEvent.RECONNECTING,
            {
                "attempt": self.reconnect_attempts,
                "maxAttempts": self.config.max_reconnect_attempts,
            },
        )

        logger.info(f"Reconnecting in {delay}s (attempt {self.reconnect_attempts})")
        await asyncio.sleep(delay)

        try:
            await self.connect()
        except Exception as e:
            logger.error(f"Reconnection failed: {e}")
            await self._reconnect()
