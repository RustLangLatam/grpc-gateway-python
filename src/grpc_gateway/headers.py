"""HTTP header <-> gRPC metadata mapping, compatible with Go grpc-gateway."""

from __future__ import annotations

import base64
import binascii
import re
from collections.abc import Callable, Iterable, Mapping, Sequence

from .errors import GatewayError

__all__ = ["default_header_mapper", "parse_timeout", "to_http_headers", "to_metadata"]

METADATA_HEADER_PREFIX = "grpc-metadata-"
METADATA_PREFIX = "grpcgateway-"
OUTGOING_HEADER_PREFIX = "Grpc-Metadata-"
OUTGOING_TRAILER_PREFIX = "Grpc-Trailer-"

#: IANA permanent request headers, forwarded as ``grpcgateway-<name>``.
_PERMANENT = frozenset(
    {
        "accept",
        "accept-charset",
        "accept-language",
        "accept-ranges",
        "authorization",
        "cache-control",
        "content-type",
        "cookie",
        "date",
        "expect",
        "from",
        "host",
        "if-match",
        "if-modified-since",
        "if-none-match",
        "if-schedule-tag-match",
        "if-unmodified-since",
        "max-forwards",
        "origin",
        "pragma",
        "referer",
        "user-agent",
        "via",
        "warning",
    }
)
#: Keys that must never reach the upstream HTTP/2 connection (protocol errors or spoofing).
_FORBIDDEN = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-connection",
        "transfer-encoding",
        "upgrade",
        "te",
        "host",
        "content-length",
        "content-type",
        "user-agent",
        "http2-settings",
    }
)
_VALID_KEY = re.compile(r"[0-9a-z_.\-]+")
_TIMEOUT = re.compile(r"(\d{1,8})([HMSmun])")
_TIMEOUT_UNITS = {"H": 3600.0, "M": 60.0, "S": 1.0, "m": 1e-3, "u": 1e-6, "n": 1e-9}

HeaderMapper = Callable[[str], "str | None"]
Metadata = list[tuple[str, "str | bytes"]]


def default_header_mapper(name: str) -> str | None:
    """Metadata key for a lower-case request header, or ``None`` to drop it.

    IANA permanent headers become ``grpcgateway-<name>`` and ``Grpc-Metadata-<name>`` becomes ``<name>``.
    """
    if name in _PERMANENT:
        return METADATA_PREFIX + name
    if name.startswith(METADATA_HEADER_PREFIX):
        return name[len(METADATA_HEADER_PREFIX) :]
    return None


def _is_gateway_owned(key: str) -> bool:
    """Keys only the gateway sets; ``Grpc-Metadata-*`` cannot inject them."""
    return key == "authorization" or key.startswith(METADATA_PREFIX) or key.startswith("x-forwarded-")


def to_metadata(
    headers: Sequence[tuple[str, str]], client: str | None, mapper: HeaderMapper = default_header_mapper
) -> Metadata:
    """Outgoing gRPC metadata for request ``headers`` (lower-case names) from address ``client``."""
    md: Metadata = []
    forwarded_for: list[str] = []
    forwarded_host = host = None
    for name, value in headers:
        if name == "x-forwarded-for":
            if _is_plain(value):
                forwarded_for.append(value)
            continue
        if name == "x-forwarded-host":
            if _is_plain(value):
                forwarded_host = value
            continue
        if name == "host":
            host = value
        if name == "grpc-timeout":
            continue
        if name == "authorization":
            _put(md, "authorization", value)
        key = mapper(name)
        if key is not None and not (name.startswith(METADATA_HEADER_PREFIX) and _is_gateway_owned(key.lower())):
            _put(md, key.lower(), value)
    if host is not None and not _is_plain(host):
        host = None
    if forwarded_host or host:
        _put(md, "x-forwarded-host", forwarded_host or host)
    if client:
        forwarded_for.append(client)
    if forwarded_for:
        _put(md, "x-forwarded-for", ", ".join(forwarded_for))
    return md


def _put(md: Metadata, key: str, value: str) -> None:
    if not key or key.startswith(("grpc-", ":")) or key in _FORBIDDEN or not _VALID_KEY.fullmatch(key):
        return
    if key.endswith("-bin"):
        md.append((key, _decode_binary(key, value)))
    elif _is_plain(value):
        md.append((key, value))


def _is_plain(value: str) -> bool:
    return value.isascii() and value.isprintable()


def _decode_binary(key: str, value: str) -> bytes:
    v = value.strip()
    try:
        altchars = b"-_" if ("-" in v or "_" in v) else None
        return base64.b64decode(v + "=" * (-len(v) % 4), altchars=altchars, validate=True)
    except (binascii.Error, ValueError) as e:
        raise GatewayError.invalid_argument(f"invalid binary header {key}: {e}") from None


def to_http_headers(md: Iterable[tuple[str, str | bytes]] | None, prefix: str) -> list[tuple[str, str]]:
    """Metadata as ``(name, value)`` HTTP headers with ``prefix``; reserved ``grpc-*`` keys are skipped."""
    grouped: dict[str, list[str]] = {}
    for key, value in md or ():
        if key.startswith("grpc-"):
            continue
        text = base64.b64encode(value).decode() if isinstance(value, bytes) else value
        grouped.setdefault(key, []).append(text)
    return [(prefix + key, ", ".join(values)) for key, values in grouped.items()]


def parse_timeout(value: str) -> float:
    """Seconds for a ``Grpc-Timeout`` header value such as ``100m``."""
    m = _TIMEOUT.fullmatch(value.strip())
    if not m:
        raise GatewayError.invalid_argument(f"invalid Grpc-Timeout header: {value}")
    return int(m.group(1)) * _TIMEOUT_UNITS[m.group(2)]


def first(headers: Mapping[str, list[str]], name: str) -> str | None:
    values = headers.get(name)
    return values[0] if values else None
