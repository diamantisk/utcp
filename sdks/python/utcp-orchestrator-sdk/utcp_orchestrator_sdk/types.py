"""Type definitions for UTCP Orchestrator SDK - gRPC-based"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional


@dataclass
class OrchestratorConfig:
    """Configuration for Orchestrator client."""

    endpoint: str
    """gRPC endpoint (e.g., 'localhost:50052')"""

    credentials: Optional[Any] = None
    """gRPC credentials (optional, uses insecure if None)"""

    options: Optional[List[tuple]] = None
    """gRPC channel options"""


@dataclass
class ExecuteFlowOptions:
    """Options for executing a flow."""

    flow_name: str
    """Name of the flow to execute"""

    inputs: Dict[str, Any]
    """Flow input parameters"""

    session_id: Optional[str] = None
    """Session ID (auto-generated if not provided)"""

    stream_partials: bool = True
    """Enable streaming partial responses"""

    scope: str = ""
    """Scope for tool access"""

    trace_id: Optional[str] = None
    """Trace ID for distributed tracing"""


@dataclass
class FlowStarted:
    """Flow started event."""

    session_id: str
    flow_name: str
    started_at: datetime


@dataclass
class FlowPartial:
    """Flow partial response (streaming update)."""

    data: Dict[str, Any]
    stage: str
    content_type: str
    timestamp: datetime


@dataclass
class FlowOutput:
    """Flow output (final result)."""

    data: Dict[str, Any]
    actions_taken: List[str]
    duration_ms: int
    completed_at: datetime


@dataclass
class FlowDeferred:
    """Flow deferred (human-in-loop)."""

    resume_token: str
    reason: str
    context: Dict[str, Any]
    ttl_seconds: int
    deferred_at: datetime


@dataclass
class FlowFailed:
    """Flow failed."""

    error_code: str
    error_message: str
    stage: str
    context: Dict[str, Any]
    failed_at: datetime


@dataclass
class FlowLog:
    """Flow log message."""

    level: str
    message: str
    timestamp: datetime
    metadata: Dict[str, Any]


@dataclass
class FlowInfo:
    """Flow metadata."""

    name: str
    description: str
    version: str
    inputs: List["FlowParameter"]
    outputs: List["FlowParameter"]
    tags: List[str]
    enabled: bool
    required_scope: str


@dataclass
class FlowParameter:
    """Flow parameter definition."""

    name: str
    type: str
    required: bool
    description: str
    default_value: Optional[Any] = None


@dataclass
class BlockHandlerMetadata:
    """Block handler metadata."""

    block_types: List[str]
    name: str
    description: str


@dataclass
class BlockResult:
    """Result of processing a block."""

    block_type: str
    rendered_data: Any
    actions: List["BlockAction"]


@dataclass
class BlockAction:
    """Action that can be taken on a block."""

    action_id: str
    action_type: str
    label: str
    data: Any


class BlockHandler(ABC):
    """Abstract base class for block handlers."""

    @abstractmethod
    def can_handle(self, block_type: str) -> bool:
        """Check if this handler can process the given block type."""
        pass

    @abstractmethod
    def handle_block(self, block_type: str, data: Dict[str, Any]) -> BlockResult:
        """Handle a structured block and return processed result."""
        pass

    @abstractmethod
    def metadata(self) -> BlockHandlerMetadata:
        """Get metadata about this handler."""
        pass


class MessageHandler(ABC):
    """Abstract base class for message handlers."""

    @abstractmethod
    def get_block_handlers(self) -> List[BlockHandler]:
        """Get all block handlers."""
        pass

    @abstractmethod
    async def handle_text(self, text: str) -> None:
        """Handle text response."""
        pass

    @abstractmethod
    async def handle_partial(self, partial: FlowPartial) -> None:
        """Handle streaming partial."""
        pass

    @abstractmethod
    async def handle_output(self, output: FlowOutput) -> None:
        """Handle final output."""
        pass

    @abstractmethod
    async def handle_flow_started(self, started: FlowStarted) -> None:
        """Handle flow started."""
        pass

    @abstractmethod
    async def handle_deferred(self, deferred: FlowDeferred) -> None:
        """Handle deferred flow."""
        pass

    async def handle_failed(self, failed: FlowFailed) -> None:
        """Handle flow failed (optional)."""
        raise Exception(f"Flow failed: {failed.error_message}")

    async def handle_log(self, log: FlowLog) -> None:
        """Handle flow log (optional)."""
        print(f"[{log.level}] {log.message}")


@dataclass
class ResumeFlowOptions:
    """Options for resuming a flow."""

    resume_token: str
    resume_data: Dict[str, Any]
    trace_id: Optional[str] = None


# Type alias for callbacks
FlowResponseCallback = Callable[[Any], None]
