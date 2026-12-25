"""Python gateway on :8088 in front of Go grpc-gateway's example gRPC server on :9090.

Registers the same services as Go's examples/internal/gateway. Args: descriptor set, service-config YAML,
and optionally the ASGI server (uvicorn, the default, or hypercorn).
"""

from __future__ import annotations

import asyncio
import sys

from grpc_gateway import Gateway, load_http_rules

PKG = "grpc.gateway.examples.internal.proto.examplepb."
SERVICES = {
    PKG + name
    for name in (
        "EchoService",
        "UnannotatedEchoService",
        "StreamService",
        "ABitOfEverythingService",
        "FlowCombination",
        "ExcessBodyService",
        "NonStandardService",
        "ResponseBodyService",
    )
}


async def healthz(scope, receive, send):
    await send({"type": "http.response.start", "status": 200 if scope["path"] == "/healthz" else 404, "headers": []})
    await send({"type": "http.response.body", "body": b""})


def main() -> None:
    descriptor_set, service_config = sys.argv[1], sys.argv[2]
    server = sys.argv[3] if len(sys.argv) > 3 else "uvicorn"
    gateway = Gateway(
        target="localhost:9090",
        descriptor_sets=[descriptor_set],
        http_rules=load_http_rules(service_config),
        service_filter=SERVICES.__contains__,
    )
    app = gateway
    print(f"python gateway ({server}) on :8088 with {len(gateway.bindings)} bindings", flush=True)
    if server == "hypercorn":
        from hypercorn.asyncio import serve
        from hypercorn.config import Config

        config = Config()
        config.bind = ["127.0.0.1:8088"]
        asyncio.run(serve(_with_healthz(app), config))
    else:
        import uvicorn

        uvicorn.run(_with_healthz(app), host="127.0.0.1", port=8088, log_level="warning")


def _with_healthz(app):
    async def wrapped(scope, receive, send):
        if scope["type"] == "http" and scope["path"] == "/healthz":
            await healthz(scope, receive, send)
        else:
            await app(scope, receive, send)

    return wrapped


if __name__ == "__main__":
    main()
