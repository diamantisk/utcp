"""HTTP-based Orchestrator client for simple non-streaming requests."""

import logging
from typing import Any, Dict, List, Optional

import aiohttp

from .types import (
    ChatMessage,
    ChatResponse,
    FlowExecuteRequest,
    FlowExecuteResponse,
)

logger = logging.getLogger(__name__)


class OrchestratorHttpClient:
    """HTTP client for UTCP Flow Orchestrator (non-streaming)."""

    def __init__(self, http_url: str, access_token: Optional[str] = None):
        """
        Initialize the HTTP client.

        Args:
            http_url: Base HTTP URL of orchestrator
            access_token: Optional JWT access token
        """
        self.http_url = http_url.rstrip("/")
        self.access_token = access_token
        self.session: Optional[aiohttp.ClientSession] = None

    async def __aenter__(self) -> "OrchestratorHttpClient":
        """Async context manager entry."""
        self.session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Async context manager exit."""
        if self.session:
            await self.session.close()

    def _headers(self) -> Dict[str, str]:
        """Build HTTP headers."""
        headers = {"Content-Type": "application/json"}
        if self.access_token:
            headers["Authorization"] = f"Bearer {self.access_token}"
        return headers

    async def chat(
        self,
        message: str,
        session_id: str,
        history: Optional[List[ChatMessage]] = None,
    ) -> ChatResponse:
        """
        Send a chat message (non-streaming).

        Args:
            message: User message
            session_id: Session identifier
            history: Optional conversation history

        Returns:
            Chat response from assistant

        Raises:
            aiohttp.ClientError: If request fails
        """
        if not self.session:
            self.session = aiohttp.ClientSession()

        payload = {
            "message": message,
            "sessionId": session_id,
            "history": [msg.dict() for msg in (history or [])],
        }

        url = f"{self.http_url}/chat"
        async with self.session.post(url, json=payload, headers=self._headers()) as resp:
            resp.raise_for_status()
            data = await resp.json()
            return ChatResponse(
                message=ChatMessage(**data["message"]),
                tools_used=data.get("toolsUsed", []),
                metadata=data.get("metadata"),
            )

    async def execute_flow(self, request: FlowExecuteRequest) -> FlowExecuteResponse:
        """
        Execute a Rhai workflow.

        Args:
            request: Flow execution request

        Returns:
            Flow execution result

        Raises:
            aiohttp.ClientError: If request fails
        """
        if not self.session:
            self.session = aiohttp.ClientSession()

        payload = {
            "flowName": request.flow_name,
            "params": request.params,
            "context": request.context or {},
        }

        url = f"{self.http_url}/execute"
        async with self.session.post(url, json=payload, headers=self._headers()) as resp:
            resp.raise_for_status()
            data = await resp.json()
            return FlowExecuteResponse(
                result=data["result"],
                execution_time_ms=data["executionTimeMs"],
                metadata=data.get("metadata"),
            )

    async def get_history(self, session_id: str) -> List[ChatMessage]:
        """
        Get conversation history for a session.

        Args:
            session_id: Session identifier

        Returns:
            List of chat messages

        Raises:
            aiohttp.ClientError: If request fails
        """
        if not self.session:
            self.session = aiohttp.ClientSession()

        url = f"{self.http_url}/history/{session_id}"
        async with self.session.get(url, headers=self._headers()) as resp:
            resp.raise_for_status()
            data = await resp.json()
            return [ChatMessage(**msg) for msg in data.get("history", [])]

    async def clear_history(self, session_id: str) -> None:
        """
        Clear conversation history for a session.

        Args:
            session_id: Session identifier

        Raises:
            aiohttp.ClientError: If request fails
        """
        if not self.session:
            self.session = aiohttp.ClientSession()

        url = f"{self.http_url}/history/{session_id}"
        async with self.session.delete(url, headers=self._headers()) as resp:
            resp.raise_for_status()

    async def close(self) -> None:
        """Close the HTTP session."""
        if self.session:
            await self.session.close()
            self.session = None
