from __future__ import annotations

import socket
import sys
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "examples"))

from generate import generate  # noqa: E402

GEN = generate(ROOT / "examples" / "gen")
sys.path.insert(0, str(GEN))
DESCRIPTOR_SET = GEN / "library.pb"

from library_service import LibraryService  # noqa: E402

from grpc_gateway import Gateway  # noqa: E402


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
async def upstream():
    import grpc
    from example.v1 import library_pb2_grpc

    service = LibraryService()
    server = grpc.aio.server()
    library_pb2_grpc.add_LibraryServiceServicer_to_server(service, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    yield f"127.0.0.1:{port}", service
    await server.stop(None)


def make_gateway(target: str, **options) -> Gateway:
    options.setdefault("descriptor_sets", [DESCRIPTOR_SET])
    options.setdefault("unbound_methods", True)
    options.setdefault("max_request_bytes", 64 * 1024)
    return Gateway(target=target, **options)


@pytest.fixture(scope="session")
async def gateway(upstream):
    gw = make_gateway(upstream[0])
    yield gw
    await gw.aclose()


@pytest.fixture
async def client(gateway):
    transport = httpx.ASGITransport(app=gateway, client=("127.0.0.1", 5555))
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8080") as c:
        yield c
