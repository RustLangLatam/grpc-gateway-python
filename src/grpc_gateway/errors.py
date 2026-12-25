"""Errors raised while transcoding a request, and gRPC to HTTP status mapping."""

from __future__ import annotations

import grpc

__all__ = ["GatewayError", "http_status"]

_HTTP_STATUS = {
    grpc.StatusCode.OK: 200,
    grpc.StatusCode.CANCELLED: 499,
    grpc.StatusCode.UNKNOWN: 500,
    grpc.StatusCode.INVALID_ARGUMENT: 400,
    grpc.StatusCode.DEADLINE_EXCEEDED: 504,
    grpc.StatusCode.NOT_FOUND: 404,
    grpc.StatusCode.ALREADY_EXISTS: 409,
    grpc.StatusCode.PERMISSION_DENIED: 403,
    grpc.StatusCode.UNAUTHENTICATED: 401,
    grpc.StatusCode.RESOURCE_EXHAUSTED: 429,
    grpc.StatusCode.FAILED_PRECONDITION: 400,
    grpc.StatusCode.ABORTED: 409,
    grpc.StatusCode.OUT_OF_RANGE: 400,
    grpc.StatusCode.UNIMPLEMENTED: 501,
    grpc.StatusCode.INTERNAL: 500,
    grpc.StatusCode.UNAVAILABLE: 503,
    grpc.StatusCode.DATA_LOSS: 500,
}


def http_status(code: grpc.StatusCode) -> int:
    """HTTP status for a gRPC code, as Go grpc-gateway's ``HTTPStatusFromCode``."""
    return _HTTP_STATUS.get(code, 500)


class GatewayError(Exception):
    """A request the gateway rejects before or instead of calling upstream."""

    def __init__(self, code: grpc.StatusCode, message: str, http: int | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.http = http if http is not None else http_status(code)

    @classmethod
    def invalid_argument(cls, message: str) -> GatewayError:
        return cls(grpc.StatusCode.INVALID_ARGUMENT, message)
