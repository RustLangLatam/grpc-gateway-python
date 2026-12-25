"""Behaviour that needs a real HTTP server: client disconnects and incremental streaming."""

from __future__ import annotations

import asyncio
import contextlib

import httpx
import pytest
import uvicorn
from conftest import free_port, make_gateway


@contextlib.asynccontextmanager
async def serving(app):
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, port=port, log_level="warning", lifespan="off"))
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.01)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await task


@pytest.fixture
async def base_url(upstream):
    gw = make_gateway(upstream[0])
    async with serving(gw) as url:
        yield url
    await gw.aclose()


async def test_client_disconnect_cancels_upstream_call(base_url, upstream):
    service = upstream[1]
    service.cancelled.clear()
    async with httpx.AsyncClient(base_url=base_url) as c:
        request = asyncio.create_task(c.get("/v1/hold"))
        await asyncio.sleep(0.3)
        request.cancel()  # closes the connection while upstream is idle
        with contextlib.suppress(asyncio.CancelledError):
            await request
    await asyncio.wait_for(service.cancelled.wait(), timeout=5)


async def test_deadline_from_grpc_timeout_header(base_url):
    async with httpx.AsyncClient(base_url=base_url) as c:
        r = await c.get("/v1/hold", headers={"grpc-timeout": "200m"})
    assert (r.status_code, r.json()["code"]) == (504, 4)


async def test_streams_over_real_server(base_url):
    async with httpx.AsyncClient(base_url=base_url) as c:
        lines = []
        async with c.stream("GET", "/v1/shelves/1/books:stream") as r:
            async for line in r.aiter_lines():
                lines.append(line)
        chat = await c.post("/v1/chat", content='{"text":"a"}\n{"text":"b"}')
    assert len(lines) == 2
    assert chat.text.splitlines() == ['{"result":{"text":"A"}}', '{"result":{"text":"B"}}']


async def test_lifespan_closes_owned_channel(upstream):
    gw = make_gateway(upstream[0])
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(gw, port=port, log_level="warning", lifespan="on"))
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.01)
    async with httpx.AsyncClient() as c:
        assert (await c.get(f"http://127.0.0.1:{port}/v1/shelves/1/books/1")).status_code == 200
    assert gw._channel is not None
    server.should_exit = True
    await task
    assert gw._channel is None
