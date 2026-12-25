"""Python gateway on :8080 for Go grpc-gateway's browser tests (examples/internal/browser).

Like Go's example gateway it serves the OpenAPI files under /openapiv2/ and answers CORS, here with
Starlette's middleware: the page runs on :8000. Args: descriptor set, service-config YAML, examplepb dir.
"""

from __future__ import annotations

import sys

import uvicorn
from gateway import SERVICES
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.middleware.cors import CORSMiddleware
from starlette.routing import Mount
from starlette.staticfiles import StaticFiles

from grpc_gateway import Gateway, load_http_rules


def main() -> None:
    descriptor_set, service_config, openapi_dir = sys.argv[1:4]
    gateway = Gateway(
        target="localhost:9090",
        descriptor_sets=[descriptor_set],
        http_rules=load_http_rules(service_config),
        service_filter=SERVICES.__contains__,
    )
    app = Starlette(
        routes=[Mount("/openapiv2", StaticFiles(directory=openapi_dir)), Mount("/", gateway)],
        middleware=[Middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])],
    )
    uvicorn.run(app, host="127.0.0.1", port=8080, log_level="warning")


if __name__ == "__main__":
    main()
