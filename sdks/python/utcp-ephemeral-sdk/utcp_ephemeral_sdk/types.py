"""Type definitions"""

from enum import Enum
from typing import Any, Dict, List, Optional
from pydantic import BaseModel


class ParamType(str, Enum):
    """Parameter types"""
    STRING = "string"
    INTEGER = "integer"
    NUMBER = "number"
    BOOLEAN = "boolean"
    ARRAY = "array"
    OBJECT = "object"
    NULL = "null"


class Param(BaseModel):
    """Parameter definition"""
    name: str
    type: ParamType
    description: str = ""
    required: bool = False
    default: Optional[Any] = None


class ToolExample(BaseModel):
    """Tool usage example"""
    description: str
    input: Dict[str, Any]
    output: Dict[str, Any]


class ToolInterface(BaseModel):
    """Tool interface definition"""
    description: str
    input_params: List[Param] = []
    output_params: List[Param] = []
    examples: List[ToolExample] = []
    tags: List[str] = []
    metadata: Optional[Dict[str, Any]] = None
