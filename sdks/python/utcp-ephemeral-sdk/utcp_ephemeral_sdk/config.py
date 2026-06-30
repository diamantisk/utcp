"""Configuration module"""

from dataclasses import dataclass
from datetime import timedelta
from typing import Optional


@dataclass
class ClientConfig:
    """Client configuration"""

    endpoint: str = "127.0.0.1:50053"
    session_id: Optional[str] = None
    tenant_id: Optional[str] = None
    jwt_token: Optional[str] = None
    api_key: Optional[str] = None
    use_tls: bool = False
    transport: str = "grpc"  # "grpc" or "websocket"
    heartbeat_interval: timedelta = timedelta(seconds=30)
    connect_timeout: timedelta = timedelta(seconds=10)
    tool_prefix: str = "local"

    def validate(self) -> None:
        """Validate configuration"""
        if not self.endpoint:
            raise ValueError("Endpoint is required")

        if not self.jwt_token and not self.api_key:
            raise ValueError("Authentication required (JWT token or API key)")

        if not self.session_id and not self.tenant_id:
            raise ValueError("Scope required (session ID or tenant ID)")

    def get_auth_token(self) -> str:
        """Get authentication token"""
        return self.jwt_token or self.api_key or ""
