"""Transport implementations"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Dict, Optional

from .config import ClientConfig
from .errors import ConnectionError


@dataclass
class Message:
    """Transport message"""
    type: str
    data: Optional[Dict[str, Any]] = None


class Transport(ABC):
    """Transport interface"""

    @abstractmethod
    async def connect(self) -> None:
        """Connect to gateway"""
        pass

    @abstractmethod
    async def send(self, msg: Message) -> None:
        """Send a message"""
        pass

    @abstractmethod
    async def receive(self) -> Message:
        """Receive a message"""
        pass

    @abstractmethod
    async def close(self) -> None:
        """Close connection"""
        pass


class GRPCTransport(Transport):
    """gRPC transport (stub)"""

    def __init__(self, config: ClientConfig):
        self.config = config

    async def connect(self) -> None:
        # TODO: Implement gRPC connection
        pass

    async def send(self, msg: Message) -> None:
        # TODO: Implement gRPC send
        pass

    async def receive(self) -> Message:
        # TODO: Implement gRPC receive
        return Message(type="heartbeat_ack")

    async def close(self) -> None:
        pass


class WebSocketTransport(Transport):
    """WebSocket transport (stub)"""

    def __init__(self, config: ClientConfig):
        self.config = config

    async def connect(self) -> None:
        # TODO: Implement WebSocket connection
        pass

    async def send(self, msg: Message) -> None:
        # TODO: Implement WebSocket send
        pass

    async def receive(self) -> Message:
        # TODO: Implement WebSocket receive
        return Message(type="heartbeat_ack")

    async def close(self) -> None:
        pass


async def create_transport(config: ClientConfig) -> Transport:
    """Create transport based on configuration"""
    if config.transport == "grpc":
        return GRPCTransport(config)
    elif config.transport == "websocket":
        return WebSocketTransport(config)
    else:
        raise ValueError(f"Unsupported transport: {config.transport}")
