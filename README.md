# gRPC Gateway for Python

[![Python](https://img.shields.io/badge/Python-3.11+-3776AB.svg?style=flat&logo=python&logoColor=white)](https://www.python.org)
[![gRPC](https://img.shields.io/badge/grpcio-1.66+-blue.svg?style=flat&logo=grpc)](https://github.com/grpc/grpc)
[![Protobuf](https://img.shields.io/badge/Protobuf-6.31+-green.svg?style=flat&logo=protocol-buffers)](https://github.com/protocolbuffers/protobuf)
[![ASGI](https://img.shields.io/badge/ASGI-3.0-purple.svg?style=flat)](https://asgi.readthedocs.io)
[![License](https://img.shields.io/badge/license-Apache_2.0-blue.svg)](LICENSE)

> **⚠️ WARNING: Work In Progress ⚠️**
>
> This project is under **active development** and intended for **testing and experimentation**.
> It has **NOT** been verified in production environments. Breaking changes may occur at any time.

A reverse proxy that translates a RESTful HTTP/JSON API into gRPC, driven by the `google.api.http`
annotations in your `.proto` files. It is a plain ASGI application, so it runs under uvicorn
or Hypercorn and mounts inside FastAPI, Starlette, Litestar, Django or Quart.

> **Note:** This is a Python implementation of the Go [grpc-gateway](https://github.com/grpc-ecosystem/grpc-gateway)
> and a sibling of [grpc-gateway-rust](https://github.com/RustLangLatam/grpc-gateway-rust) and
> [grpc-gateway-java](https://github.com/RustLangLatam/grpc-gateway-java). It keeps the same HTTP contract
> (paths, JSON mapping, error bodies, headers), so clients cannot tell the implementations apart.

---

## 📖 Table of Contents

- [Introduction](#introduction)
- [Features](#features)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Getting Started](#getting-started)
- [Framework Integration](#framework-integration)
- [HTTP Mapping Reference](#http-mapping-reference)
- [Configuration](#configuration)
- [Examples](#examples)
- [Go Conformance](#go-conformance)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [License](#license)

---

## Introduction

`grpc-gateway-python` reads your gRPC service definitions and exposes every method that has a
`google.api.http` annotation as an HTTP/JSON endpoint. It forwards each call to the upstream gRPC
server with `grpc.aio`.

As in the Java version, **no code generation step is needed**. Protobuf descriptors carry the HTTP
annotations at run time, so the gateway builds its routes when it starts. You can feed it:

- **a descriptor set** (`protoc --include_imports --descriptor_set_out=api.pb`). The gateway then
  needs no Python stubs, and can proxy services written in Go, Rust, Java or any other language;
- **descriptors from generated modules**: `library_pb2.DESCRIPTOR.services_by_name["LibraryService"]`.

## Features

- **JSON transcoding** with the protobuf JSON mapping (lowerCamelCase names, enums as strings,
  well-known types, `int64` as strings), with grpc-gateway's defaults: unpopulated fields are
  printed (unset message fields as `null`, as Go's `protojson`) and unknown fields are ignored.
- **Go compatibility**, checked against Go's own integration suite: 27 of its 29 tests pass, and the
  2 that fail need HTTP/1.1 trailers, which no ASGI server sends (see [Go Conformance](#go-conformance)).
  Covered behaviour includes `update_mask` inferred from `PATCH` bodies, the form-`POST` fallback
  for long `GET` queries and `501` for a path bound only to other methods.
- **Full `google.api.http` support**: every verb, `custom`, `body`, `response_body`,
  `additional_bindings`, custom verbs (`:archive`), nested and multi-segment path variables, and
  rules from a service config (`http.rules` in YAML) on top of the annotations.
- **Query parameters**: scalars, enums, repeated fields, maps (`labels[key]=value`), nested messages
  (`filter.author=x`), well-known types (`ts=2024-01-02T03:04:05Z`) and `oneof` validation.
- **All four RPC types**: unary, server streaming, client streaming and bidirectional streaming,
  with newline-delimited JSON. Bidirectional streams are full duplex: each response line is written
  as soon as upstream sends it, while the request body is still being read.
- **Client disconnects cancel the upstream call**, idle unary calls included. ASGI servers report
  the disconnect, so a closed browser tab frees the gRPC call at once.
- **`google.api.HttpBody`** for raw uploads and streamed downloads.
- **Rich errors**: `google.rpc.Status` JSON bodies, including `details` such as `ErrorInfo`, and
  gRPC codes mapped to HTTP statuses.
- **Content negotiation**: send `Accept: application/x-protobuf` to receive binary protobuf.
- **Secure defaults**: request-size limit (4 MiB, applied while reading, streams included); header
  allow-list (hop-by-hop and reserved `grpc-*` headers are never forwarded, and `Grpc-Metadata-*`
  cannot forge `authorization`, `grpcgateway-*` or `x-forwarded-*`); upstream addresses, Python
  exceptions and `DebugInfo` stack traces never reach clients.
- **Deadlines**: the `Grpc-Timeout` request header is honoured, capped by an optional maximum,
  with an optional default.
- **Fails fast**: invalid templates, unknown fields and duplicate bindings stop the gateway at
  start-up instead of failing on the first request.

## Architecture

```
            HTTP/JSON                                    gRPC (HTTP/2)
 client ───────────────▶ ASGI server ──▶ Gateway ────────────────────────▶ gRPC server
                         (uvicorn,        │  routes from google.api.http
                          Hypercorn)      │  json_format ⇄ protobuf
                                          │  grpc.aio generic calls
```

| Module | Role |
|--------|------|
| `path_template` | Parses and matches `google.api.http` path templates, including the Go verb rule (`{id}:custom:verb`). |
| `routes` | One `Route` per binding, validated against the descriptors and sorted most specific first. |
| `transcoder` | Builds the request message from path, query and body; encodes responses, streams and errors. |
| `headers` | HTTP header ⇄ gRPC metadata mapping, `Grpc-Timeout`. |
| `gateway` | The ASGI app: matching, the upstream call, streaming, disconnects, lifespan. |

### Request Flow

1. The ASGI server hands the request to `Gateway`, which matches the raw path against the routes.
2. The transcoder builds the request message: body first, then path variables and query parameters.
3. `grpc.aio` sends it upstream with the mapped metadata and deadline.
4. Responses are written as JSON (or protobuf, or raw `HttpBody` bytes); stream messages are written
   one line each, as they arrive.
5. If the HTTP client disconnects first, the upstream call is cancelled.

## Prerequisites

- **Python 3.11+**
- **grpcio 1.66+**, **protobuf 6.31+** and **googleapis-common-protos** (installed with the package)
- An **ASGI server** (uvicorn, Hypercorn) or a framework that runs one
- `protoc` or `grpcio-tools` to compile a descriptor set

## Getting Started

### 1. Annotate your service

```protobuf
import "google/api/annotations.proto";

service LibraryService {
  rpc GetBook(GetBookRequest) returns (Book) {
    option (google.api.http) = {get: "/v1/{name=shelves/*/books/*}"};
  }
  rpc CreateBook(CreateBookRequest) returns (Book) {
    option (google.api.http) = {post: "/v1/{parent=shelves/*}/books" body: "book"};
  }
}
```

Compile it into a descriptor set:

```bash
python -m grpc_tools.protoc -I protos --include_imports --descriptor_set_out=api.pb protos/library.proto
```

### 2. Install it

Until the first release reaches PyPI, install it from GitHub:

```bash
pip install "grpc-gateway-python @ git+https://github.com/RustLangLatam/grpc-gateway-python@main"
# once released:
pip install grpc-gateway-python            # add [yaml] to read service-config YAML files
```

### 3. Point it at your gRPC server

```python
# app.py
from grpc_gateway import Gateway

app = Gateway(target="localhost:9090", descriptor_sets=["api.pb"])
```

```bash
uvicorn app:app --port 8080
```

### 4. Call it

```bash
curl localhost:8080/v1/shelves/1/books/1
# {"name":"shelves/1/books/1","title":"Dune","author":"Frank Herbert","pageCount":412,...}
```

## Framework Integration

`Gateway` is an ASGI app. In every framework it is mounted, not wrapped, so the framework's own
routes, middleware and OpenAPI keep working beside it. Paths are matched relative to the mount
point.

| Framework | How |
|-----------|-----|
| uvicorn / Hypercorn | `uvicorn app:gateway`: the gateway answers lifespan events and closes its channel on shutdown. |
| **FastAPI** | `app.mount("/api", gateway)` |
| **Starlette** | `Starlette(routes=[Mount("/api", app=gateway)])` |
| **Litestar** | `@asgi("/api", is_mount=True)` handler that awaits `gateway(scope, receive, send)` |
| **Django** | `Gateway(..., fallback=get_asgi_application())` in `asgi.py`: unmatched requests go to Django |
| **Quart** and any ASGI app | `fallback=app`, or mount it with the framework's ASGI mount |

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI
from grpc_gateway import Gateway

gateway = Gateway(target="dns:///library:9090", descriptor_sets=["api.pb"])


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await gateway.aclose()  # mounted apps get no lifespan events of their own


app = FastAPI(lifespan=lifespan)
app.mount("/api", gateway)  # GET /api/v1/shelves/1/books/1
```

Each framework is exercised in `tests/test_frameworks.py`, under a prefix, with a percent-encoded
path.

**Trailers.** Go's gateway sends gRPC trailers as HTTP trailers (`Grpc-Trailer-*`) when the client
sends `TE: trailers`. This gateway does the same on servers that offer the ASGI
`http.response.trailers` extension: Hypercorn does, over HTTP/2. uvicorn does not, and Hypercorn
does not over HTTP/1.1. There, a unary call's trailers are sent as headers, and a stream's are
dropped.

## HTTP Mapping Reference

### Request binding

| Source | Rule |
|--------|------|
| Path variables | Bound to the named field (`{book.name=...}` sets `book.name`). Single-segment variables are fully percent-decoded; multi-segment ones (`**`, `shelves/*`) keep `%2F`. |
| Body | `body: "*"` maps the whole request; `body: "field"` maps one field. Content types `application/json` or `application/x-protobuf`. Path variables are merged on top. As in Go, only the first JSON value is read. |
| Query parameters | Used only when the body is not `"*"`. Proto names and JSON names are accepted. Parameters naming a field already bound by the path or body, and unknown parameters, are ignored. An unknown enum name is rejected with `400`. |
| Repeated path variables | `/v1/items/{ids}` with `/v1/items/1,2,3` sets `ids = [1, 2, 3]`. |
| `PATCH` field masks | With `body: "field"` and exactly one `google.protobuf.FieldMask` field, an empty mask is filled from the keys present in the JSON body. |
| Form fallback | A `POST` with `Content-Type: application/x-www-form-urlencoded` on a path that only has a `GET` binding runs that binding, with the form fields as query parameters. `X-HTTP-Method-Override` selects another method. |
| Streaming requests | Client and bidirectional streams read a sequence of JSON objects from the body (newline-delimited or concatenated). An empty body is a stream of zero messages. |

### Response mapping

| Case | Body |
|------|------|
| Unary | The response message (or its `response_body` field) as JSON, `200` by default. The server can override the status by sending an `x-http-code` header. |
| Server streaming | Newline-delimited JSON: `{"result": {...}}` per message, then `{"error": {...}}` if the stream fails after it has started. |
| `google.api.HttpBody` | Raw bytes with the message's `content_type`. Streams are written chunk by chunk, each followed by `\n` and ended by an `{"error": ...}` line on failure, as in Go. |
| Errors | `{"code": 5, "message": "...", "details": [...]}` (`google.rpc.Status`). |

### Status codes

| gRPC | HTTP | gRPC | HTTP |
|------|------|------|------|
| `OK` | 200 | `RESOURCE_EXHAUSTED` | 429 |
| `CANCELLED` | 499 | `FAILED_PRECONDITION` | 400 |
| `UNKNOWN` | 500 | `ABORTED` | 409 |
| `INVALID_ARGUMENT` | 400 | `OUT_OF_RANGE` | 400 |
| `DEADLINE_EXCEEDED` | 504 | `UNIMPLEMENTED` | 501 |
| `NOT_FOUND` | 404 | `INTERNAL` | 500 |
| `ALREADY_EXISTS` | 409 | `UNAVAILABLE` | 503 |
| `PERMISSION_DENIED` | 403 | `DATA_LOSS` | 500 |
| `UNAUTHENTICATED` | 401 | | |

Gateway-side errors: no route → `404`; a path bound only to other HTTP methods → `501`
(`UNIMPLEMENTED`, as in Go) with an `Allow` header; oversized body → `413`. `UNAUTHENTICATED`
responses carry a `WWW-Authenticate` header.

### Headers

| Direction | Rule |
|-----------|------|
| HTTP → gRPC | `Grpc-Metadata-Foo` → `foo`; IANA permanent headers (`Accept`, `Cookie`, `User-Agent`, ...) → `grpcgateway-<name>`; `Authorization` → `authorization`; `X-Forwarded-For` / `X-Forwarded-Host` are added. `-Bin` headers are base64-decoded. Other headers, hop-by-hop headers and reserved `grpc-*` keys are dropped. |
| gRPC → HTTP | Response headers → `Grpc-Metadata-<key>`; trailers → `Grpc-Trailer-<key>` when the request sends `TE: trailers` (see [Trailers](#framework-integration)). |
| Deadline | `Grpc-Timeout: 500m` (units `H M S m u n`) sets the upstream deadline. |

Replace the incoming rule with `Gateway(header_mapper=lambda name: ...)`: it receives the lower-case
header name and returns the metadata key, or `None` to drop the header.

## Configuration

| `Gateway(...)` argument | Default |
|-------------------------|---------|
| `target` *or* `channel` | — (exactly one: `target` makes the gateway own the channel; `channel` is a `grpc.aio.Channel` you own) |
| `credentials` | `None` (plaintext); pass `grpc.ssl_channel_credentials()` for TLS |
| `load_balancing_policy` | grpcio's `pick_first` |
| `channel_options` | `()`: any grpcio channel argument |
| `descriptor_sets` / `services` | — |
| `http_rules` | annotations only; `load_http_rules("api.yaml")` reads a service config |
| `service_filter` | all services |
| `unbound_methods` | `False`; `True` exposes methods without rules as `POST /pkg.Service/Method` |
| `max_request_bytes` | `4 MiB`, for a whole client stream too (`0` disables it) |
| `default_timeout` / `max_timeout` | none / none (set `max_timeout` for public endpoints) |
| `fallback` | `None` → `404` JSON; an ASGI app receives unmatched requests and lifespan events |

### Load balancing

Out of the box, all gateway traffic goes to **one** gRPC backend, even if `target` resolves to ten:
grpcio's default policy is `pick_first`. The gateway does no balancing of its own. Every call goes
through the `grpc.aio` channel, just as the Go gateway relies on grpc-go. To spread calls, resolve
every backend and pick `round_robin`:

```python
Gateway(target="dns:///orders-headless.shop.svc.cluster.local:9090", load_balancing_policy="round_robin", ...)
```

On Kubernetes the headless Service matters. A `ClusterIP` Service balances TCP connections, not
requests, and gRPC keeps one HTTP/2 connection open for a long time, so every call would reach the
same pod.

`round_robin` over DNS has a catch: the name is resolved again only when a connection fails, so pods
added by a scale-up get no traffic until then. Set `grpc.max_connection_age_ms` on the gRPC servers
so connections are recycled and the gateway re-resolves.

grpcio itself ignores an unknown policy name (it logs an error and uses `pick_first`), so the
gateway rejects one at start-up. For a policy it does not list, pass `("grpc.lb_policy_name", name)`
in `channel_options`.

Several gateway processes (uvicorn `--workers`, replicas) need nothing special: the gateway keeps no
state between requests, and each stream lives in one HTTP request.

### Security notes

- Routes are tried most-specific first (custom verbs, then literal segments, then `*`, then `**`),
  so `/v1/users/me` wins over `/v1/users/{id}` regardless of declaration order.
- Like grpc-gateway, request bodies are parsed as JSON whatever their `Content-Type`. If upstream
  services trust forwarded cookies, add CSRF protection and CORS in your framework.
- Put authentication in the framework (FastAPI dependencies, Starlette middleware) or in the gRPC
  server; the gateway forwards `Authorization` and does not inspect it.

## Examples

`examples/` holds the library service used by the tests. Start it with its gateway:

```bash
pip install -e . --group dev
python examples/generate.py                 # stubs and examples/gen/library.pb
python examples/serve.py                    # gRPC on :9090, gateway on :8080
```

Then, from another terminal:

```bash
curl localhost:8080/v1/shelves/1/books/1
curl -X PATCH localhost:8080/v1/shelves/1/books/2 -d '{"pageCount": 400}'
curl localhost:8080/v1/shelves/1/books:stream
curl -X POST localhost:8080/v1/chat -d '{"text":"hi"} {"text":"yo"}'
```

## Go Conformance

| ASGI server | Tests of Go's suite passed |
|-------------|----------------------------|
| uvicorn | 27 / 29 |
| Hypercorn | 27 / 29 |

These are the tests of the
[Go integration suite](https://github.com/grpc-ecosystem/grpc-gateway/tree/main/examples/internal/integration),
unchanged. Go's example gRPC server is the upstream, Go's tests are the client, and this gateway
sits between them in place of Go's. `TestEcho` and `TestABE` fail on both servers for the same
reason: they read `Grpc-Trailer-*` as HTTP/1.1 trailers, and neither server can send those through
ASGI (see [Trailers](#framework-integration)). The gateway sends them where the server allows it;
`tests/test_gateway.py::TestTrailers` checks that path.

Go's suite covers only the 8 example services that have a Go server. After it, the script also runs
`conformance/go_examples.py` on the other 18 services: the 17 of `examples/internal/proto` that have
no server and no HTTP tests in Go (`WrappersService`, `OpaqueEcommerceService`, `Camel_Case_service`,
the visibility and OpenAPI-merge services, ...) and `examples/internal/helloworld`, whose path
variables are wrapper types (`/say/int64val/{int64Val}`):

- an echo server built from the descriptors answers every method;
- each of their 43 bindings gets an HTTP request built from its template, and the values sent in
  the path must come back;
- value-level checks cover every wrapper type as a body and as a path variable, the opaque API's
  nested path variables and streams, enum path variables and unbound methods.

Result: 87 checks, 0 failures. It does not compare against Go's output for these services, since
Go has no server for them.

`conformance/browser.sh` runs the last part of `examples/`: the browser tests in
`examples/internal/browser`, where the JavaScript `swagger-client` calls the gateway from Chromium
(through Playwright), across origins, with the OpenAPI files Go generates. The gateway is mounted in
Starlette, which adds CORS and serves those files, as Go's example gateway does. All 8 tests pass;
Go's own spec file disables the other 2. They found one difference from Go, now fixed: unset message
fields were left out of the JSON, where Go prints `null`, and the tests compare whole objects.

To reproduce it (needs `go` and `git`):

```bash
pip install -e . --group dev && ./conformance/run.sh   # SERVERS="uvicorn hypercorn" by default
./conformance/browser.sh                               # needs node; PAGE_PORT if :8000 is taken
```

CI runs both on every push and fails on any failure other than the two trailer tests.

## Roadmap

- [x] Runtime transcoding from descriptor sets and generated descriptors
- [x] All four RPC types, `HttpBody`, field masks, form fallback
- [x] FastAPI, Starlette, Litestar, Django integration
- [x] Go integration suite in CI
- [ ] Publish to PyPI (see [RELEASING.md](RELEASING.md))
- [ ] Per-service upstream channels
- [ ] OpenAPI output for the transcoded routes
- [ ] HTTP/1.1 trailers, if an ASGI server adds them

## Contributing

```bash
pip install -e . --group dev
python -m pytest            # unit, integration and framework tests
ruff check . && ruff format --check .
./conformance/run.sh        # Go suite; needs go
```

Bug reports with a failing request (method, path, body, proto) are the most useful.

## License

Apache License 2.0. See [LICENSE](LICENSE).
