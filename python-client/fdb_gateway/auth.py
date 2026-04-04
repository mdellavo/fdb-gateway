from __future__ import annotations

from collections import namedtuple
from typing import Any

import grpc
import grpc.aio

# ---------------------------------------------------------------------------
# Sync interceptor (for grpc.intercept_channel)
# ---------------------------------------------------------------------------

_ClientCallDetails = namedtuple(
    "_ClientCallDetails",
    ["method", "timeout", "metadata", "credentials", "wait_for_ready", "compression"],
)


class _BearerInterceptor(
    grpc.UnaryUnaryClientInterceptor,
    grpc.UnaryStreamClientInterceptor,
    grpc.StreamUnaryClientInterceptor,
    grpc.StreamStreamClientInterceptor,
):
    """Sync gRPC interceptor that injects Authorization: Bearer <token>."""

    def __init__(self, token: str) -> None:
        self._header = ("authorization", f"Bearer {token}")

    def _inject(self, details: grpc.ClientCallDetails) -> _ClientCallDetails:
        metadata = list(details.metadata or [])
        metadata.append(self._header)
        return _ClientCallDetails(
            details.method,
            details.timeout,
            metadata,
            details.credentials,
            details.wait_for_ready,
            details.compression,
        )

    def intercept_unary_unary(self, cont: Any, details: Any, req: Any) -> Any:
        return cont(self._inject(details), req)

    def intercept_unary_stream(self, cont: Any, details: Any, req: Any) -> Any:
        return cont(self._inject(details), req)

    def intercept_stream_unary(self, cont: Any, details: Any, req_it: Any) -> Any:
        return cont(self._inject(details), req_it)

    def intercept_stream_stream(self, cont: Any, details: Any, req_it: Any) -> Any:
        return cont(self._inject(details), req_it)


# ---------------------------------------------------------------------------
# Async interceptor (for grpc.aio channel interceptors=[...])
# ---------------------------------------------------------------------------


class _AsyncBearerInterceptor(
    grpc.aio.UnaryUnaryClientInterceptor,
    grpc.aio.UnaryStreamClientInterceptor,
):
    """Async gRPC interceptor that injects Authorization: Bearer <token>.

    Covers all RPCs in the FDB gateway proto: unary-unary (Ping, BeginTransaction,
    Commit, Rollback, Get, Set, Delete) and unary-stream (GetRange).
    No client-streaming RPCs exist in the proto.
    """

    def __init__(self, token: str) -> None:
        self._header = ("authorization", f"Bearer {token}")

    def _inject(self, details: grpc.aio.ClientCallDetails) -> grpc.aio.ClientCallDetails:
        metadata = list(details.metadata or [])
        metadata.append(self._header)
        details.metadata = metadata
        return details

    async def intercept_unary_unary(self, cont: Any, details: Any, req: Any) -> Any:
        return await cont(self._inject(details), req)

    async def intercept_unary_stream(self, cont: Any, details: Any, req: Any) -> Any:
        return await cont(self._inject(details), req)
