"""Ephemeral Gateway client implementation"""

import asyncio
import logging
from typing import Any, Callable, Dict, Optional, List
from dataclasses import dataclass

from .config import ClientConfig
from .types import ToolInterface
from .transport import create_transport, Transport, Message
from .errors import EphemeralError, ConnectionError, ToolRegistrationError

logger = logging.getLogger(__name__)


@dataclass
class ClientEvent:
    """Client event"""
    type: str
    data: Any = None


class EphemeralClient:
    """Ephemeral Gateway client"""

    def __init__(self, config: ClientConfig):
        self.config = config
        self.transport: Optional[Transport] = None
        self.tools: Dict[str, "RegisteredTool"] = {}
        self.event_queue: asyncio.Queue[ClientEvent] = asyncio.Queue()
        self._running = False
        self._tasks: List[asyncio.Task] = []

    async def connect(self) -> None:
        """Connect to the Ephemeral Gateway"""
        logger.info(f"Connecting to {self.config.endpoint}...")

        self.transport = await create_transport(self.config)
        await self.transport.connect()

        # Send client hello
        await self.transport.send(Message(
            type="client_hello",
            data={
                "session_id": self.config.session_id,
                "tenant_id": self.config.tenant_id,
                "auth_token": self.config.get_auth_token(),
            }
        ))

        await self.event_queue.put(ClientEvent(type="connected"))
        logger.info("Connected to Ephemeral Gateway")

    async def disconnect(self) -> None:
        """Disconnect from the gateway"""
        if self.transport:
            await self.transport.close()

        await self.event_queue.put(ClientEvent(type="disconnected"))
        logger.info("Disconnected from Ephemeral Gateway")

    async def register_tool(
        self,
        name: str,
        interface: ToolInterface,
        handler: Callable[[Dict[str, Any]], Any],
    ) -> None:
        """Register a tool"""
        full_name = self._build_tool_name(name)

        logger.info(f"Registering tool: {full_name}")

        # Store tool
        self.tools[full_name] = RegisteredTool(
            name=full_name,
            interface=interface,
            handler=handler,
        )

        # Send registration
        if not self.transport:
            raise ConnectionError("Not connected")

        await self.transport.send(Message(
            type="register_tool",
            data={
                "tool_name": full_name,
                "interface": interface.dict(),
            }
        ))

        await self.event_queue.put(ClientEvent(type="tool_registered", data=full_name))
        logger.info(f"Tool registered: {full_name}")

    async def unregister_tool(self, name: str) -> None:
        """Unregister a tool"""
        full_name = self._build_tool_name(name)

        if full_name in self.tools:
            del self.tools[full_name]

        if self.transport:
            await self.transport.send(Message(
                type="unregister_tool",
                data={"tool_name": full_name}
            ))

        await self.event_queue.put(ClientEvent(type="tool_unregistered", data=full_name))
        logger.info(f"Tool unregistered: {full_name}")

    async def run(self) -> None:
        """Run the client event loop"""
        self._running = True

        # Start heartbeat task
        heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        self._tasks.append(heartbeat_task)

        # Start receiver task
        receiver_task = asyncio.create_task(self._receiver_loop())
        self._tasks.append(receiver_task)

        try:
            await receiver_task
        finally:
            self._running = False
            heartbeat_task.cancel()

    def events(self) -> asyncio.Queue[ClientEvent]:
        """Get the event queue"""
        return self.event_queue

    async def _heartbeat_loop(self) -> None:
        """Send periodic heartbeats"""
        while self._running:
            await asyncio.sleep(self.config.heartbeat_interval.total_seconds())

            if self.transport:
                try:
                    await self.transport.send(Message(type="heartbeat"))
                    logger.debug("Sent heartbeat")
                except Exception as e:
                    logger.warning(f"Failed to send heartbeat: {e}")
                    break

    async def _receiver_loop(self) -> None:
        """Receive and handle messages"""
        if not self.transport:
            raise ConnectionError("Not connected")

        while self._running:
            try:
                msg = await self.transport.receive()
                await self._handle_message(msg)
            except Exception as e:
                logger.error(f"Receiver error: {e}")
                await self.event_queue.put(ClientEvent(type="error", data=str(e)))
                break

    async def _handle_message(self, msg: Message) -> None:
        """Handle received message"""
        if msg.type == "invoke_assignment":
            await self._handle_invocation(msg)
        elif msg.type == "heartbeat_ack":
            logger.debug("Received heartbeat ACK")
        elif msg.type == "disconnect":
            logger.info(f"Server disconnect: {msg.data.get('reason')}")
            self._running = False

    async def _handle_invocation(self, msg: Message) -> None:
        """Handle tool invocation"""
        data = msg.data
        invocation_id = data["invocation_id"]
        tool_name = data["tool_name"]
        params = data["parameters"]

        tool = self.tools.get(tool_name)
        if not tool:
            logger.warning(f"Tool not found: {tool_name}")
            if self.transport:
                await self.transport.send(Message(
                    type="execution_failure",
                    data={
                        "invocation_id": invocation_id,
                        "error": f"Tool not found: {tool_name}",
                    }
                ))
            return

        # Execute in background task
        asyncio.create_task(self._execute_tool(invocation_id, tool, params))

    async def _execute_tool(
        self,
        invocation_id: str,
        tool: "RegisteredTool",
        params: Dict[str, Any],
    ) -> None:
        """Execute a tool handler"""
        if not self.transport:
            return

        try:
            # Send started
            await self.transport.send(Message(
                type="execution_started",
                data={"invocation_id": invocation_id}
            ))

            # Execute handler
            result = await tool.handler(params)

            # Send success
            await self.transport.send(Message(
                type="execution_success",
                data={
                    "invocation_id": invocation_id,
                    "result": result,
                }
            ))

            await self.event_queue.put(
                ClientEvent(type="invocation_completed", data=invocation_id)
            )

        except Exception as e:
            # Send failure
            await self.transport.send(Message(
                type="execution_failure",
                data={
                    "invocation_id": invocation_id,
                    "error": str(e),
                }
            ))

            await self.event_queue.put(
                ClientEvent(
                    type="invocation_failed",
                    data={"invocation_id": invocation_id, "error": str(e)},
                )
            )

    def _build_tool_name(self, name: str) -> str:
        """Build full tool name with prefix"""
        if name.startswith("ephemeral."):
            return name

        if self.config.tool_prefix:
            return f"ephemeral.{self.config.tool_prefix}.{name}"
        else:
            return f"ephemeral.{name}"


@dataclass
class RegisteredTool:
    """Registered tool information"""
    name: str
    interface: ToolInterface
    handler: Callable[[Dict[str, Any]], Any]
