"""The example library: gRPC on :9090 and the gateway on :8080 (run ``examples/generate.py`` first)."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import uvicorn

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE / "gen")]

from library_service import serve  # noqa: E402

from grpc_gateway import Gateway  # noqa: E402


async def main() -> None:
    grpc_server = await serve(9090)
    gateway = Gateway(target="localhost:9090", descriptor_sets=[HERE / "gen" / "library.pb"])
    print("gRPC on :9090, HTTP/JSON on :8080:", *gateway.bindings, sep="\n  ")
    try:
        await uvicorn.Server(uvicorn.Config(gateway, port=8080)).serve()
    finally:
        await grpc_server.stop(None)


if __name__ == "__main__":
    asyncio.run(main())
