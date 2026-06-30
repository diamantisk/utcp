"""UTCP Ephemeral SDK for Python

Python SDK for UTCP Ephemeral Gateway - Enable your Python applications
to register and execute tools locally.
"""

from .client import EphemeralClient
from .config import ClientConfig
from .types import ToolInterface, Param, ParamType
from .errors import (
    EphemeralError,
    ConnectionError,
    AuthenticationError,
    ToolRegistrationError,
    InvocationError,
)

__version__ = "0.1.0"

__all__ = [
    "EphemeralClient",
    "ClientConfig",
    "ToolInterface",
    "Param",
    "ParamType",
    "EphemeralError",
    "ConnectionError",
    "AuthenticationError",
    "ToolRegistrationError",
    "InvocationError",
]
