"""HTTP request <-> protobuf message conversion."""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import parse_qsl

import grpc
from google.protobuf import descriptor_pool as _pool
from google.protobuf import json_format, message_factory
from google.protobuf.descriptor import Descriptor, FieldDescriptor
from google.protobuf.message import DecodeError, Message
from google.rpc import status_pb2

from .errors import GatewayError
from .routes import FIELD_MASK, HTTP_BODY, Route, is_map, is_message, resolve

__all__ = ["Transcoder", "is_protobuf", "prefers_protobuf"]

log = logging.getLogger(__name__)

JSON = "application/json"
PROTOBUF = "application/x-protobuf"
_MAP_KEY = re.compile(r"^(.*)\[(.*)\]$")
_TRUE = {"1", "t", "T", "TRUE", "true", "True"}
_FALSE = {"0", "f", "F", "FALSE", "false", "False"}
_BOOL_WRAPPER = "google.protobuf.BoolValue"


def is_protobuf(mime: str | None) -> bool:
    return bool(mime) and ("application/x-protobuf" in mime or "application/protobuf" in mime)


def prefers_protobuf(accept: str | None) -> bool:
    """Whether the ``Accept`` header ranks protobuf above JSON."""
    best, protobuf = -1.0, False
    for entry in (accept or "").split(","):
        mime, *params = (p.strip() for p in entry.split(";"))
        q = 1.0
        for p in params:
            if p.startswith("q="):
                try:
                    q = float(p[2:])
                except ValueError:
                    q = 0.0
        proto = is_protobuf(mime)
        if q > best and (proto or mime in (JSON, "*/*", "application/*")):
            best, protobuf = q, proto
    return protobuf


def message_class(d: Descriptor) -> type[Message]:
    return message_factory.GetMessageClass(d)


def _scalar(leaf: FieldDescriptor, value: str) -> Any:
    """A path or query string as the JSON value protobuf's parser expects for ``leaf``."""
    if leaf.type == FieldDescriptor.TYPE_ENUM:
        # As Go: a known name or a number. The parser would drop an unknown name silently.
        if value not in leaf.enum_type.values_by_name and not value.lstrip("-").isdigit():
            raise GatewayError.invalid_argument(f"{value!r} is not a valid value for {leaf.enum_type.full_name}")
        return value
    is_bool = leaf.type == FieldDescriptor.TYPE_BOOL or (
        is_message(leaf) and leaf.message_type.full_name == _BOOL_WRAPPER
    )
    if not is_bool:
        return value
    if value in _TRUE:
        return True
    if value in _FALSE:
        return False
    raise GatewayError.invalid_argument(f"invalid boolean for field {leaf.name}: {value!r}")


def _assign(root: dict, chain: list[FieldDescriptor], values: list[str], map_key: str | None) -> None:
    obj = root
    for f in chain[:-1]:
        if not isinstance(obj.get(f.name), dict):
            obj[f.name] = {}
        obj = obj[f.name]
    leaf = chain[-1]
    if map_key is not None or is_map(leaf):
        if map_key is None or not is_map(leaf):
            raise GatewayError.invalid_argument(f"use {leaf.name}[key]=value only for map fields")
        obj.setdefault(leaf.name, {})[map_key] = _scalar(leaf.message_type.fields_by_name["value"], values[-1])
    elif leaf.is_repeated:
        obj.setdefault(leaf.name, []).extend(_scalar(leaf, v) for v in values)
    elif len(values) > 1:
        raise GatewayError.invalid_argument(f"too many values for field {leaf.name}: {values}")
    else:
        obj[leaf.name] = _scalar(leaf, values[0])


def parse_query(raw: str) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    try:
        pairs = parse_qsl(raw, keep_blank_values=True, errors="strict")
    except (UnicodeDecodeError, ValueError) as e:
        raise GatewayError.invalid_argument(f"malformed query string: {e}") from None
    for k, v in pairs:
        out.setdefault(k, []).append(v)
    return out


def _common_prefix(a: list[str], b: list[str]) -> bool:
    n = min(len(a), len(b))
    return a[:n] == b[:n]


def field_mask_paths(body: Any, type_: Descriptor | None) -> list[str]:
    """Update-mask paths for a PATCH body, as Go's ``FieldMaskFromRequestBody``."""
    paths: list[str] = []
    _collect(body, type_, "", paths)
    return sorted(paths)


def _collect(node: Any, type_: Descriptor | None, path: str, paths: list[str]) -> None:
    if not isinstance(node, dict) or not node:
        if path:
            paths.append(path)
        return
    if type_ is None:
        raise GatewayError.invalid_argument("JSON structure did not match request type")
    for key, value in node.items():
        f = type_.fields_by_name.get(key) or next((c for c in type_.fields if c.json_name == key), None)
        if f is None:
            raise GatewayError.invalid_argument(f'could not find field "{key}" in {type_.full_name}')
        child = f"{path}.{f.name}" if path else f.name
        msg = f.message_type.full_name if is_message(f) else ""
        if msg in ("google.protobuf.Struct", "google.protobuf.Value"):
            _blind(child, value, paths)
        elif msg == "google.protobuf.Any" and not f.is_repeated:
            if not isinstance(value, dict) or "@type" not in value:
                raise GatewayError.invalid_argument(f"could not find field @type in {key}")
            paths.append(child)
        elif f.is_repeated:  # lists and maps are replaced whole
            paths.append(child)
        else:
            _collect(value, f.message_type if msg else None, child, paths)


def _blind(path: str, node: Any, paths: list[str]) -> None:
    if not isinstance(node, dict):
        paths.append(path)
        return
    for k, v in node.items():
        if isinstance(v, dict):
            _blind(f"{path}.{k}", v, paths)
        else:
            paths.append(f"{path}.{k}")


def _json(body: bytes) -> Any:
    """The body's first JSON value; as Go's ``json.Decoder``, anything after it is ignored."""
    try:
        text = body.decode()
        return json.JSONDecoder().raw_decode(text, len(text) - len(text.lstrip()))[0]
    except (ValueError, UnicodeDecodeError, RecursionError) as e:
        raise GatewayError.invalid_argument(f"invalid JSON body: {e}") from None


def _with_nulls(msg: Message, value: Any) -> Any:
    """As Go's protojson ``EmitUnpopulated``: unset fields with presence, outside any oneof, print as null.

    ``MessageToDict`` already prints the others (scalars, repeated, maps); well-known types keep their
    own JSON form.
    """
    if not isinstance(value, dict) or msg.DESCRIPTOR.full_name.startswith("google.protobuf."):
        return value
    for f in msg.DESCRIPTOR.fields:
        if f.containing_oneof is not None:  # real oneofs and proto3 optional's synthetic ones
            continue
        if f.is_repeated:
            items = value.get(f.json_name)
            if is_map(f) and f.message_type.fields_by_name["value"].message_type is not None:
                for k, v in getattr(msg, f.name).items():
                    _with_nulls(v, items.get(str(k).lower() if isinstance(k, bool) else str(k)))
            elif f.message_type is not None:
                for v, item in zip(getattr(msg, f.name), items or (), strict=False):
                    _with_nulls(v, item)
        elif not f.has_presence:
            continue
        elif not msg.HasField(f.name):
            value[f.json_name] = None
        elif f.message_type is not None:
            _with_nulls(getattr(msg, f.name), value.get(f.json_name))
    return value


def _initialized(msg: Message) -> Message:
    """Rejects a missing proto2 ``required`` field with 400, as Go's protojson does."""
    errors: list[str] = []
    if not msg.IsInitialized(errors):
        raise GatewayError.invalid_argument(f"required fields not set: {', '.join(errors)}")
    return msg


class Transcoder:
    def __init__(self, pool: _pool.DescriptorPool | None = None):
        self._pool = pool

    # ------------------------------------------------------------------ requests

    def parse_into(self, value: Any, msg: Message) -> None:
        try:
            json_format.ParseDict(value, msg, ignore_unknown_fields=True, descriptor_pool=self._pool)
        except (json_format.ParseError, ValueError, TypeError) as e:  # wrappers raise plain ValueError
            raise GatewayError.invalid_argument(str(e)) from None

    def request_message(
        self, route: Route, body: bytes, content_type: str | None, path_vars: Mapping[str, str], raw_query: str
    ) -> Message:
        type_ = route.method.input_type
        msg = message_class(type_)()
        if route.body == "*":
            self._merge_body(msg, body, content_type)
        elif route.body_field is not None:
            self._merge_body_field(msg, route.body_field, body, content_type)
        params: dict = {}
        for name, value in path_vars.items():
            chain = route.path_fields[name]
            _assign(params, chain, value.split(",") if chain[-1].is_repeated else [value], None)
        if route.body != "*":
            self._bind_query(params, type_, raw_query, route.bound_field_paths())
        if params:
            bound = message_class(type_)()
            self.parse_into(params, bound)
            msg.MergeFrom(bound)
        self._infer_update_mask(route, msg, body, content_type)
        return _initialized(msg)

    def stream_message(self, type_: Descriptor, value: Any) -> Message:
        msg = message_class(type_)()
        self.parse_into(value, msg)
        return _initialized(msg)

    def _merge_body(self, msg: Message, body: bytes, content_type: str | None) -> None:
        if msg.DESCRIPTOR.full_name == HTTP_BODY:
            if content_type:
                msg.content_type = content_type
            msg.data = body
        elif not body:
            return
        elif is_protobuf(content_type):
            try:
                msg.MergeFromString(body)
            except DecodeError as e:
                raise GatewayError.invalid_argument(f"invalid protobuf body: {e}") from None
        else:
            self.parse_into(_json(body), msg)

    def _merge_body_field(self, msg: Message, f: FieldDescriptor, body: bytes, content_type: str | None) -> None:
        if is_message(f) and not f.is_repeated:
            sub = getattr(msg, f.name)
            self._merge_body(sub, body, content_type)
            sub.SetInParent()
            return
        if not body:
            return
        if is_protobuf(content_type):
            raise GatewayError.invalid_argument("protobuf body requires a message body field")
        self.parse_into({f.name: _json(body)}, msg)

    def _bind_query(self, params: dict, type_: Descriptor, raw: str, bound: list[list[str]]) -> None:
        for key, values in parse_query(raw).items():
            map_key = None
            m = _MAP_KEY.match(key)
            if m:
                key, map_key = m.group(1), m.group(2)
            try:
                chain = resolve(type_, key, allow_json_name=True)
            except ValueError as e:
                raise GatewayError.invalid_argument(str(e)) from None
            if chain is None:
                continue  # unknown query parameters are ignored
            names = [f.name for f in chain]
            if any(_common_prefix(b, names) for b in bound):
                continue
            _assign(params, chain, values, map_key)

    def _infer_update_mask(self, route: Route, msg: Message, body: bytes, content_type: str | None) -> None:
        if route.http_method != "PATCH" or route.body_field is None or not body or is_protobuf(content_type):
            return
        masks = [
            f
            for f in msg.DESCRIPTOR.fields
            if not f.is_repeated and is_message(f) and f.message_type.full_name == FIELD_MASK
        ]
        if len(masks) != 1 or getattr(msg, masks[0].name).paths:
            return
        target = route.body_field.message_type if is_message(route.body_field) else None
        getattr(msg, masks[0].name).paths.extend(field_mask_paths(_json(body), target))

    # ----------------------------------------------------------------- responses

    def to_json(self, msg: Message) -> str:
        value = json_format.MessageToDict(msg, always_print_fields_with_no_presence=True, descriptor_pool=self._pool)
        return json.dumps(_with_nulls(msg, value), separators=(",", ":"), ensure_ascii=False)

    def encode_response(self, route: Route, msg: Message, protobuf: bool) -> tuple[str, bytes]:
        """``(content_type, body)`` for a response message, honouring ``response_body``."""
        f = route.response_field
        if f is None:
            return self._encode(msg, protobuf)
        if is_message(f) and not f.is_repeated:
            return self._encode(getattr(msg, f.name), protobuf)
        whole = json.loads(self.to_json(msg))
        value = whole.get(f.json_name, whole.get(f.name))
        return JSON, json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()

    def _encode(self, msg: Message, protobuf: bool) -> tuple[str, bytes]:
        if msg.DESCRIPTOR.full_name == HTTP_BODY:
            return msg.content_type or "application/octet-stream", msg.data
        if protobuf:
            return PROTOBUF, msg.SerializeToString()
        return JSON, self.to_json(msg).encode()

    # -------------------------------------------------------------------- errors

    def encode_error(
        self, code: grpc.StatusCode, message: str, trailers: tuple[tuple[str, str | bytes], ...] | None = None
    ) -> bytes:
        """A ``google.rpc.Status`` JSON body; details from ``grpc-status-details-bin`` minus ``DebugInfo``."""
        status = status_pb2.Status(code=code.value[0], message=message)
        raw = next((v for k, v in trailers or () if k == "grpc-status-details-bin"), None)
        if isinstance(raw, bytes):
            try:
                details = status_pb2.Status.FromString(raw)
                if details.code == status.code:
                    status.details.extend(
                        d for d in details.details if not d.type_url.endswith("/google.rpc.DebugInfo")
                    )
            except DecodeError:
                log.debug("ignoring malformed grpc-status-details-bin")
        for pool in (self._pool, None):
            try:
                value = json_format.MessageToDict(
                    status, always_print_fields_with_no_presence=True, descriptor_pool=pool
                )
                break
            except (TypeError, KeyError, json_format.SerializeToJsonError):
                continue
        else:
            del status.details[:]
            value = json_format.MessageToDict(status, always_print_fields_with_no_presence=True)
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
