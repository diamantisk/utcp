"""Error definitions"""


class EphemeralError(Exception):
    """Base error class"""
    pass


class ConnectionError(EphemeralError):
    """Connection error"""
    pass


class AuthenticationError(EphemeralError):
    """Authentication error"""
    pass


class ToolRegistrationError(EphemeralError):
    """Tool registration error"""
    pass


class InvocationError(EphemeralError):
    """Tool invocation error"""
    pass


class TimeoutError(EphemeralError):
    """Timeout error"""
    pass


class ConfigError(EphemeralError):
    """Configuration error"""
    pass
