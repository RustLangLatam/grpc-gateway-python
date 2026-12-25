"""The ASGI application: HTTP/JSON in, gRPC upstream."""

from __future__ import annotations

import asyncio
import codecs
import json
import logging
import os
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, MutableMapping
from typing import Any
from urllib.parse import quote, unquote

import grpc
from google.api import http_pb2
from google.protobuf import descriptor_pb2, descriptor_pool
from google.protobuf.descriptor import ServiceDescriptor
from google.protobuf.message import Message

from .errors import GatewayError, http_status
from .headers import (
    OUTGOING_HEADER_PREFIX,
    OUTGOING_TRAILER_PREFIX,
    HeaderMapper,
    default_header_mapper,
    parse_timeout,
    to_http_headers,
    to_metadata,
)
from .routes import Route, build_routes
from .transcoder import JSON, Transcoder, message_class, prefers_protobuf

__all__ = ["Gateway"]

log = logging.getLogger(__name__)

Scope = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[MutableMapping[str, Any]]]
Send = Callable[[MutableMapping[str, Any]], Awaitable[None]]
ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]

_FORM = "application/x-www-form-urlencoded"
_TRAILERS_EXTENSION = "http.response.trailers"
_DEFAULT_MAX_REQUEST_BYTES = 4 * 1024 * 1024


class _ClientGone(Exception):
    """The HTTP client disconnected; nothing more can be sent."""


class _Request:
    def __init__(self, scope: Scope, receive: Receive, limit: int):
        self.scope = scope
        self.method: str = scope["method"]
        self.headers = [(k.decode("latin-1").lower(), v.decode("latin-1")) for k, v in scope.get("headers", ())]
        self._receive = receive
        self._limit = limit
        self._read = 0
        self._consumed = False
        self._body: bytes | None = None
        self._finished = asyncio.Event()
        self.raw_path = _raw_path(scope)
        self.raw_query = scope.get("query_string", b"").decode("latin-1")

    def header(self, name: str) -> str | None:
        return next((v for k, v in self.headers if k == name), None)

    @property
    def client(self) -> str | None:
        client = self.scope.get("client")
        return client[0] if client else None

    async def stream(self) -> AsyncIterator[bytes]:
        while not self._consumed:
            message = await self._receive()
            if message["type"] == "http.disconnect":
                raise _ClientGone
            chunk = message.get("body", b"")
            self._read += len(chunk)
            if 0 < self._limit < self._read:
                raise GatewayError(
                    grpc.StatusCode.RESOURCE_EXHAUSTED, f"request body exceeds {self._limit} bytes", http=413
                )
            self._consumed = not message.get("more_body", False)
            if self._consumed:
                self._finished.set()
            if chunk:
                yield chunk

    async def body(self) -> bytes:
        if self._body is None:
            self._body = b"".join([c async for c in self.stream()])
        return self._body

    async def wait_disconnect(self) -> None:
        await self._finished.wait()  # whoever reads the body owns receive() until then
        while (await self._receive())["type"] != "http.disconnect":
            pass


class _Response:
    def __init__(self, send: Send, request: _Request):
        self._send = send
        self.started = False
        extensions = request.scope.get("extensions") or {}
        self.trailers_allowed = _TRAILERS_EXTENSION in extensions and "trailers" in (request.header("te") or "")
        self._trailers_announced = False
        self.headers: list[tuple[str, str]] = []

    async def start(self, status: int, content_type: str, trailers: bool = False) -> None:
        headers = [*self.headers, ("content-type", content_type)]
        self._trailers_announced = trailers
        message: dict[str, Any] = {
            "type": "http.response.start",
            "status": status,
            "headers": _encode_headers(headers),
        }
        if trailers:
            message["trailers"] = True
        self.started = True
        await self._emit(message)

    async def write(self, data: bytes, more: bool = True) -> None:
        await self._emit({"type": "http.response.body", "body": data, "more_body": more})

    async def finish(self, trailers: list[tuple[str, str]] = ()) -> None:
        await self.write(b"", more=False)
        if self._trailers_announced:
            await self._emit(
                {"type": _TRAILERS_EXTENSION, "headers": _encode_headers(trailers), "more_trailers": False}
            )

    async def _emit(self, message: dict[str, Any]) -> None:
        try:
            await self._send(message)
        except OSError as e:
            raise _ClientGone from e


def _encode_headers(headers: list[tuple[str, str]]) -> list[tuple[bytes, bytes]]:
    """Header values come partly from upstream (status messages): control characters are dropped."""
    return [(k.lower().encode("latin-1"), _CONTROL.sub("", v).encode("latin-1", "replace")) for k, v in headers]


LOAD_BALANCING_POLICIES = frozenset({"pick_first", "round_robin", "weighted_round_robin"})
"""Policies grpcio ships for plain targets; pass others as ``("grpc.lb_policy_name", name)`` in channel_options."""

_CONTROL = re.compile(r"[\x00-\x1f\x7f]")


_NON_SPACE = re.compile(r"\S")
_IN_OBJECT = re.compile(r'[{}\[\]"]')
_IN_STRING = re.compile(r'["\\]')
_MAX_DEPTH = 100


class _ObjectFramer:
    """Splits concatenated JSON objects arriving in chunks, scanning every character once."""

    def __init__(self) -> None:
        self._pieces: list[str] = []
        self._depth = 0
        self._in_string = False
        self._escaped = False

    def feed(self, chunk: str) -> list[str]:
        done: list[str] = []
        i, start, n = 0, 0, len(chunk)
        while i < n:
            if self._escaped:
                self._escaped, i = False, i + 1
                continue
            if self._depth == 0:
                m = _NON_SPACE.search(chunk, i)
                if m is None:
                    return done
                if m.group() != "{":
                    raise ValueError("expected an object")
                self._depth, start, i = 1, m.start(), m.end()
                continue
            m = (_IN_STRING if self._in_string else _IN_OBJECT).search(chunk, i)
            if m is None:
                break
            c, i = m.group(), m.end()
            if self._in_string:
                if c == '"':
                    self._in_string = False
                else:  # a backslash: the next character is escaped
                    self._escaped = True
            elif c == '"':
                self._in_string = True
            elif c in "{[":
                self._depth += 1
                if self._depth > _MAX_DEPTH:
                    raise ValueError(f"nested deeper than {_MAX_DEPTH}")
            else:
                self._depth -= 1
                if self._depth == 0:
                    done.append("".join(self._pieces) + chunk[start:i])
                    self._pieces.clear()
        if self._depth:
            self._pieces.append(chunk[start:])
        return done

    def close(self) -> None:
        if self._depth:
            raise ValueError("unexpected end of stream")


def _raw_path(scope: Scope) -> str:
    """The still percent-encoded request path, relative to the app's mount point."""
    path: str = scope["path"]
    raw_bytes = scope.get("raw_path")
    if not raw_bytes:
        return quote(path, safe="/:@!$&'()*+,;=-._~")
    raw = raw_bytes.decode("latin-1")
    root = scope.get("root_path", "")
    if root and raw.startswith(root):
        return raw[len(root) :] or "/"  # Starlette/FastAPI mounts set root_path; raw_path stays absolute
    # Mounts that strip the prefix from path without setting root_path (Litestar).
    tail, decoded = path.rstrip("/"), unquote(raw).rstrip("/")
    if decoded != tail and decoded.endswith(tail):
        prefix = decoded[: len(decoded) - len(tail)]
        if raw.startswith(prefix):
            return raw[len(prefix) :] or "/"
    return raw


def _load_descriptor_set(source: bytes | str | os.PathLike) -> descriptor_pb2.FileDescriptorSet:
    if not isinstance(source, bytes):
        with open(source, "rb") as f:
            source = f.read()
    return descriptor_pb2.FileDescriptorSet.FromString(source)


class Gateway:
    """An ASGI app that transcodes HTTP/JSON to gRPC using ``google.api.http`` annotations.

    Describe the API with ``descriptor_sets`` (``protoc --include_imports --descriptor_set_out``) or
    ``services`` (descriptors from generated ``*_pb2`` modules), and reach upstream through
    ``target`` (the gateway owns the channel) or ``channel`` (a ``grpc.aio.Channel`` you own).
    """

    def __init__(
        self,
        *,
        target: str | None = None,
        channel: grpc.aio.Channel | None = None,
        credentials: grpc.ChannelCredentials | None = None,
        channel_options: Iterable[tuple[str, Any]] = (),
        load_balancing_policy: str | None = None,
        descriptor_sets: Iterable[bytes | str | os.PathLike] = (),
        services: Iterable[ServiceDescriptor] = (),
        http_rules: http_pb2.Http | None = None,
        service_filter: Callable[[str], bool] | None = None,
        unbound_methods: bool = False,
        header_mapper: HeaderMapper = default_header_mapper,
        max_request_bytes: int = _DEFAULT_MAX_REQUEST_BYTES,
        default_timeout: float | None = None,
        max_timeout: float | None = None,
        fallback: ASGIApp | None = None,
    ):
        if (target is None) == (channel is None):
            raise ValueError("give exactly one of target or channel")
        pool = None
        all_services = list(services)
        sets = list(descriptor_sets)
        if sets:
            pool = descriptor_pool.DescriptorPool()
            added: set[str] = set()
            for source in sets:
                for file in _load_descriptor_set(source).file:
                    if file.name not in added:
                        pool.Add(file)
                        added.add(file.name)
                        all_services.extend(pool.FindFileByName(file.name).services_by_name.values())
        if service_filter is not None:
            all_services = [s for s in all_services if service_filter(s.full_name)]
        self._routes = build_routes(all_services, http_rules, unbound_methods=unbound_methods)
        self._transcoder = Transcoder(pool)
        self._target = target
        self._channel = channel
        self._owns_channel = channel is None
        self._credentials = credentials
        self._channel_options = list(channel_options)
        if load_balancing_policy:
            if load_balancing_policy not in LOAD_BALANCING_POLICIES:
                # grpcio would log an error and silently use pick_first.
                raise ValueError(
                    f"unknown load_balancing_policy {load_balancing_policy!r}; one of {sorted(LOAD_BALANCING_POLICIES)}"
                )
            self._channel_options.append(("grpc.lb_policy_name", load_balancing_policy))
        self._header_mapper = header_mapper
        self._max_request_bytes = max_request_bytes
        self._default_timeout = default_timeout
        self._max_timeout = max_timeout
        self._fallback = fallback

    @property
    def bindings(self) -> list[str]:
        return [f"{r.http_method} {r.template}" for r in self._routes]

    async def aclose(self) -> None:
        """Closes the upstream channel if the gateway created it."""
        if self._owns_channel and self._channel is not None:
            await self._channel.close()
            self._channel = None

    def _upstream(self) -> grpc.aio.Channel:
        # Created on first use so that it binds to the server's running event loop.
        if self._channel is None:
            if self._credentials is not None:
                self._channel = grpc.aio.secure_channel(self._target, self._credentials, self._channel_options)
            else:
                self._channel = grpc.aio.insecure_channel(self._target, self._channel_options)
        return self._channel

    # ----------------------------------------------------------------------- ASGI

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            if self._fallback is not None:
                await self._fallback(scope, receive, send)
                return
            await self._lifespan(receive, send)
            return
        if scope["type"] != "http":
            if self._fallback is not None:
                await self._fallback(scope, receive, send)
            return
        request = _Request(scope, receive, self._max_request_bytes)
        response = _Response(send, request)
        try:
            if not await self._handle(request, response):
                if self._fallback is not None:
                    await self._fallback(scope, receive, send)
                else:
                    await self._send_error(response, GatewayError(grpc.StatusCode.NOT_FOUND, "Not Found"))
        except _ClientGone:
            log.debug("HTTP client disconnected")

    async def _lifespan(self, receive: Receive, send: Send) -> None:
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                await self.aclose()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle(self, request: _Request, response: _Response) -> bool:
        # Go's path-length fallback: a form POST may stand in for a GET whose query string is too long.
        content_type = (request.header("content-type") or "").lower()
        form = request.method == "POST" and content_type.startswith(_FORM)
        override = request.header("x-http-method-override") if form else None
        method = override.upper() if override else request.method
        fallback: tuple[Route, dict[str, str]] | None = None
        allowed: list[str] = []
        malformed = False
        for route in self._routes:
            try:
                variables = route.template.match(request.raw_path)
            except ValueError:
                malformed = True
                continue
            if variables is None:
                continue
            if route.http_method == method:
                query = await self._form_query(request) if override else request.raw_query
                await self._invoke(route, variables, request, response, query)
                return True
            if form and fallback is None and route.http_method == "GET":
                fallback = (route, variables)
            if route.http_method not in allowed:
                allowed.append(route.http_method)
        if fallback is not None:
            await self._invoke(*fallback, request, response, await self._form_query(request))
            return True
        if allowed:
            # As Go: Unimplemented (501), with the methods the path does support in Allow.
            response.headers.append(("allow", ", ".join(allowed)))
            await self._send_error(response, GatewayError(grpc.StatusCode.UNIMPLEMENTED, "Method Not Allowed"))
            return True
        if malformed:
            await self._send_error(response, GatewayError.invalid_argument("malformed path"))
            return True
        return False

    async def _form_query(self, request: _Request) -> str:
        """The query string merged with a form body; the body then reads as empty."""
        try:
            form = (await request.body()).decode()
        except UnicodeDecodeError:
            raise GatewayError.invalid_argument("form body is not UTF-8") from None
        request._body = b""
        query = request.raw_query
        return form if not query else query if not form else f"{query}&{form}"

    # ----------------------------------------------------------------- invocation

    def _timeout(self, request: _Request) -> float | None:
        header = request.header("grpc-timeout")
        timeout = parse_timeout(header) if header else self._default_timeout
        if self._max_timeout is not None and (timeout is None or timeout > self._max_timeout):
            timeout = self._max_timeout
        return timeout

    async def _invoke(
        self, route: Route, variables: dict[str, str], request: _Request, response: _Response, query: str
    ) -> None:
        call = None
        tasks: list[asyncio.Task] = []
        state = _CallState()
        try:
            metadata = to_metadata(request.headers, request.client, self._header_mapper)
            timeout = self._timeout(request)
            if timeout is not None:
                state.deadline = time.monotonic() + timeout
            call = await self._start_call(route, variables, request, query, metadata, timeout, state, tasks)

            def on_disconnect(task: asyncio.Task) -> None:
                if not task.cancelled() and task.exception() is None:
                    state.client_gone = True
                    call.cancel()

            watcher = asyncio.ensure_future(request.wait_disconnect())
            watcher.add_done_callback(on_disconnect)
            tasks.append(watcher)
            if route.method.server_streaming:
                await self._write_stream(route, call, request, response, state)
            else:
                await self._write_unary(route, call, request, response, state)
        except GatewayError as e:
            await self._send_error(response, e)
        except _ClientGone:
            raise
        except Exception:
            log.exception("gateway failure on %s", route.method.full_name)
            await self._send_error(response, GatewayError(grpc.StatusCode.INTERNAL, "internal gateway error"))
        finally:
            for task in tasks:
                task.cancel()
            if call is not None and not call.done():
                call.cancel()

    async def _start_call(self, route, variables, request, query, metadata, timeout, state, tasks):
        m = route.method
        path = route.grpc_path
        serialize = _serialize
        deserialize = message_class(m.output_type).FromString
        channel = self._upstream()
        if not m.client_streaming:
            message = self._transcoder.request_message(
                route, await request.body(), request.header("content-type"), variables, query
            )
            factory = channel.unary_stream if m.server_streaming else channel.unary_unary
            return factory(path, serialize, deserialize)(message, timeout=timeout, metadata=metadata)
        factory = channel.stream_stream if m.server_streaming else channel.stream_unary
        call = factory(path, serialize, deserialize)(timeout=timeout, metadata=metadata)
        pump = asyncio.ensure_future(self._pump(route, request, call))

        def on_pump_done(task: asyncio.Task) -> None:
            if task.cancelled():
                return
            error = task.exception()
            if error is not None:
                state.request_error = error
                call.cancel()

        pump.add_done_callback(on_pump_done)
        tasks.append(pump)
        return call

    async def _pump(self, route: Route, request: _Request, call) -> None:
        """Writes the request body, a stream of JSON objects, to a client-streaming call."""
        utf8 = codecs.getincrementaldecoder("utf-8")()
        framer = _ObjectFramer()
        type_ = route.method.input_type
        try:
            async for chunk in request.stream():
                for text in framer.feed(utf8.decode(chunk)):
                    try:
                        await call.write(self._transcoder.stream_message(type_, json.loads(text)))
                    except (grpc.aio.AioRpcError, asyncio.InvalidStateError):
                        return  # upstream already finished; its status is reported by the reader
            framer.feed(utf8.decode(b"", final=True))
            framer.close()
        except UnicodeDecodeError:
            raise GatewayError.invalid_argument("request body is not UTF-8") from None
        except ValueError as e:
            raise GatewayError.invalid_argument(f"invalid JSON stream: {e}") from None
        await call.done_writing()

    async def _write_unary(self, route, call, request: _Request, response: _Response, state: _CallState) -> None:
        try:
            message = await call
        except (grpc.aio.AioRpcError, asyncio.CancelledError) as e:
            await self._upstream_failed(e, call, response, state)
            return
        headers = list(await call.initial_metadata() or ())
        trailers = list(await call.trailing_metadata() or ())
        content_type, body = self._transcoder.encode_response(
            route, message, prefers_protobuf(request.header("accept"))
        )
        status = _status_override(headers, bool(body))
        response.headers += to_http_headers(headers, OUTGOING_HEADER_PREFIX)
        trailer_headers = self._trailer_headers(request, trailers)
        if trailer_headers and response.trailers_allowed:
            response.headers.append(("trailer", ", ".join(k for k, _ in trailer_headers)))
            await response.start(status, content_type, trailers=True)
            await response.write(body)
            await response.finish(trailer_headers)
            return
        response.headers += trailer_headers
        await response.start(status, content_type)
        await response.write(body, more=False)

    async def _write_stream(self, route, call, request: _Request, response: _Response, state: _CallState) -> None:
        json_mode = True
        try:
            while True:
                message = await call.read()
                if message is grpc.aio.EOF:
                    break
                content_type, data = self._transcoder.encode_response(route, message, False)
                if not response.started:
                    headers = list(await call.initial_metadata() or ())
                    json_mode = content_type == JSON
                    response.headers += to_http_headers(headers, OUTGOING_HEADER_PREFIX)
                    await response.start(_status_override(headers, True), content_type, response.trailers_allowed)
                # Go writes the newline delimiter after HttpBody chunks too.
                await response.write(b'{"result":' + data + b"}\n" if json_mode else data + b"\n")
        except (grpc.aio.AioRpcError, asyncio.CancelledError) as e:
            await self._upstream_failed(e, call, response, state)
            return
        trailers = list(await call.trailing_metadata() or ())
        if not response.started:
            headers = list(await call.initial_metadata() or ())
            response.headers += to_http_headers(headers, OUTGOING_HEADER_PREFIX)
            response.headers += self._trailer_headers(request, trailers)
            await response.start(_status_override(headers, False), JSON)
            await response.write(b"", more=False)
            return
        await response.finish(self._trailer_headers(request, trailers))

    async def _upstream_failed(self, error: BaseException, call, response: _Response, state: _CallState) -> None:
        if isinstance(error, asyncio.CancelledError):
            current = asyncio.current_task()
            if current is not None and current.cancelling():
                raise error  # the gateway itself is being cancelled
            if state.client_gone:
                raise _ClientGone
            if isinstance(state.request_error, GatewayError):
                gateway_error = state.request_error
                if not response.started:
                    raise gateway_error
                await response.write(
                    b'{"error":' + self._error_body(gateway_error.code, gateway_error.message) + b"}\n"
                )
                await response.finish()
                return
            if state.request_error is not None:
                raise state.request_error
            code, details, initial, trailing = grpc.StatusCode.CANCELLED, "call cancelled", (), ()
        else:
            code, details = error.code(), error.details() or ""
            if code == grpc.StatusCode.CANCELLED and state.deadline is not None and time.monotonic() >= state.deadline:
                # As grpc-go: a server that resets the stream at its deadline can beat the local timer.
                code = grpc.StatusCode.DEADLINE_EXCEEDED
            initial, trailing = error.initial_metadata() or (), error.trailing_metadata() or ()
            if code == grpc.StatusCode.UNAVAILABLE and not initial and not trailing:
                # ponytail: a bare server UNAVAILABLE looks like a local connect failure; both get the code name.
                log.warning("upstream unavailable: %s", details)
                details = code.name
        if response.started:
            # As Go, a failed stream ends with an {"error": ...} line, HttpBody streams included.
            await response.write(b'{"error":' + self._error_body(code, details, tuple(trailing)) + b"}\n")
            await response.finish(
                to_http_headers(trailing, OUTGOING_TRAILER_PREFIX) if response.trailers_allowed else ()
            )
            return
        response.headers += to_http_headers(initial, OUTGOING_HEADER_PREFIX)
        await self._send_status(response, code, details, http_status(code), tuple(trailing))

    def _trailer_headers(self, request: _Request, trailers: list) -> list[tuple[str, str]]:
        if "trailers" not in (request.header("te") or ""):
            return []
        return to_http_headers(trailers, OUTGOING_TRAILER_PREFIX)

    def _error_body(self, code: grpc.StatusCode, message: str, trailers: tuple = ()) -> bytes:
        return self._transcoder.encode_error(code, message, trailers)

    async def _send_error(self, response: _Response, error: GatewayError) -> None:
        if response.started:
            log.warning("gateway error after the response started: %s", error.message)
            await response.write(b'{"error":' + self._error_body(error.code, error.message) + b"}\n")
            await response.finish()
            return
        await self._send_status(response, error.code, error.message, error.http, ())

    async def _send_status(
        self, response: _Response, code: grpc.StatusCode, message: str, http: int, trailers: tuple
    ) -> None:
        if code == grpc.StatusCode.UNAUTHENTICATED:
            response.headers.append(("www-authenticate", message))
        await response.start(http, JSON)
        await response.write(self._error_body(code, message, trailers), more=False)


class _CallState:
    __slots__ = ("client_gone", "deadline", "request_error")

    def __init__(self) -> None:
        self.client_gone = False
        self.request_error: BaseException | None = None
        self.deadline: float | None = None


def _status_override(headers: list, has_body: bool) -> int:
    """HTTP status from an ``x-http-code`` response header, removed from ``headers``."""
    value = next((v for k, v in headers if k == "x-http-code"), None)
    if value is None:
        return 200
    headers[:] = [(k, v) for k, v in headers if k != "x-http-code"]
    try:
        code = int(str(value).strip())
    except ValueError:
        return 200
    bodyless = code in (204, 304)
    return code if 200 <= code <= 599 and not (has_body and bodyless) else 200


def _serialize(message: Message) -> bytes:
    return message.SerializeToString()
