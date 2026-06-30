"""File search tool example"""

import asyncio
import logging
from pathlib import Path
from typing import Any, Dict

from utcp_ephemeral_sdk import (
    EphemeralClient,
    ClientConfig,
    ToolInterface,
    Param,
    ParamType,
)

logging.basicConfig(level=logging.INFO)


async def main():
    # Configure client
    config = ClientConfig(
        endpoint="127.0.0.1:50053",
        session_id="python_demo",
        jwt_token="demo_token",
        tool_prefix="desktop",
    )

    client = EphemeralClient(config)

    # Connect
    await client.connect()
    print("✓ Connected to Ephemeral Gateway")

    # Define tool interface
    interface = ToolInterface(
        description="Search for files in a directory",
        input_params=[
            Param(name="path", type=ParamType.STRING, required=True),
            Param(name="pattern", type=ParamType.STRING, required=True),
            Param(name="max_results", type=ParamType.INTEGER, default=10),
        ],
        output_params=[
            Param(name="files", type=ParamType.ARRAY),
            Param(name="count", type=ParamType.INTEGER),
        ],
        tags=["filesystem", "search"],
    )

    # Define handler
    async def file_search_handler(params: Dict[str, Any]) -> Dict[str, Any]:
        path = Path(params["path"])
        pattern = params["pattern"]
        max_results = params.get("max_results", 10)

        matches = []

        try:
            if path.is_dir():
                for file in path.rglob("*"):
                    if file.is_file() and match_pattern(file.name, pattern):
                        matches.append(str(file))

                        if len(matches) >= max_results:
                            break
        except Exception as e:
            print(f"Error searching: {e}")

        return {
            "files": matches,
            "count": len(matches),
        }

    # Register tool
    await client.register_tool("file.search.v1", interface, file_search_handler)

    print("✓ File search tool registered: ephemeral.desktop.file.search.v1")
    print("  Waiting for invocations...")

    # Run event loop
    await client.run()


def match_pattern(name: str, pattern: str) -> bool:
    """Simple pattern matching with * wildcard"""
    if pattern == "*":
        return True

    if "*" in pattern:
        parts = pattern.split("*")
        idx = 0
        for i, part in enumerate(parts):
            if not part:
                continue

            pos = name[idx:].find(part)
            if pos == -1:
                return False

            if i == 0 and pos != 0:
                return False

            idx += pos + len(part)

        return True

    return name == pattern


if __name__ == "__main__":
    asyncio.run(main())
