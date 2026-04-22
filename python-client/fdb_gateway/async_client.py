from __future__ import annotations

import functools
import time
from collections.abc import Callable
from typing import Any

import grpc
import grpc.aio

from .async_transaction import AsyncTransaction
from .auth import _AsyncBearerInterceptor
from .pipeline import AsyncPipeline
from .proto import fdb_gateway_pb2 as pb2
from .proto import fdb_gateway_pb2_grpc as pb2_grpc
from .types import Key


class AsyncFdbGatewayClient:
    """
    Async gRPC client for the FDB Gateway service (uses grpc.aio).

    Usage::

        async with AsyncFdbGatewayClient("localhost:50051") as c:
            async with c.start_transaction() as tr:
                await tr.set([(Key(["ns", "k"]), Value(b"hello"))])
    """

    def __init__(
        self,
        address: str = "localhost:50051",
        *,
        credentials: grpc.ChannelCredentials | None = None,
        token: str | None = None,
    ) -> None:
        interceptors = [_AsyncBearerInterceptor(token)] if token is not None else []
        if credentials is not None:
            self._channel = grpc.aio.secure_channel(
                address, credentials, interceptors=interceptors, compression=grpc.Compression.Gzip
            )
        else:
            self._channel = grpc.aio.insecure_channel(
                address, interceptors=interceptors, compression=grpc.Compression.Gzip
            )
        self._stub = pb2_grpc.FdbGatewayStub(self._channel)

    async def ping(self) -> float:
        """Send a ping and return round-trip latency in seconds."""
        sent_at = time.perf_counter()
        resp = await self._stub.Ping(pb2.PingRequest(sent_at=sent_at))
        return time.perf_counter() - resp.sent_at

    async def start_transaction(
        self,
        *,
        prefix=None,
        tenant: str | None = None,
        transaction_options: dict | None = None,
    ) -> AsyncTransaction:
        """Open a new server-side FDB transaction.

        Pass ``prefix`` to scope all key operations to a keyspace::

            async with await client.start_transaction(prefix="users") as tr:
                await tr.set([(Key([42, "name"]), Value(b"Alice"))])
                # stored as Key(["users", 42, "name"])

        Pass ``tenant`` to open a transaction scoped to an FDB tenant::

            async with await client.start_transaction(tenant="myapp") as tr:
                await tr.set([(Key(["k"]), Value(b"v"))])

        Pass ``transaction_options`` to set FDB transaction option flags::

            async with await client.start_transaction(transaction_options={
                "priority_batch": True,
                "timeout_ms": 5000,
            }) as tr:
                ...

        See :class:`FdbGatewayClient.start_transaction` for the full list of
        supported option keys.
        """
        opts = pb2.TransactionOptions(**transaction_options) if transaction_options else None
        resp = await self._stub.BeginTransaction(
            pb2.BeginTransactionRequest(tenant_name=tenant or "", options=opts)
        )
        return AsyncTransaction(self._stub, resp.transaction_id, prefix=prefix)

    async def watch(self, key: Key, *, tenant: str | None = None) -> None:
        """Wait until the given key changes in FDB.

        The gateway registers a watch on the key, commits a short-lived
        transaction to activate it, then delivers a single event when the key
        is set, cleared, or overwritten by any transaction.

        Example::

            await client.watch(Key(["counter"]))
            # key has changed — re-read it
        """
        async for _ in self._stub.Watch(
            pb2.WatchRequest(key=pb2.Key(packed=key.pack()), tenant_name=tenant or "")
        ):
            return  # first (and only) message signals key changed
        raise RuntimeError("watch stream closed without event")

    def pipeline(self) -> AsyncPipeline:
        """
        Create an :class:`AsyncPipeline` builder for sending multiple commands in one RPC.

        Example::

            results = await (
                client.pipeline()
                .set([(Key(["ns", "k"]), Value(b"v"))])
                .get([Key(["ns", "k"])])
                .execute()
            )
        """
        return AsyncPipeline(self._stub)

    def transactional(self, func: Callable) -> Callable:
        """
        Async decorator mirroring ``fdb.transactional``.

        The decorated coroutine must accept an :class:`AsyncTransaction` as its
        first positional argument. Semantics mirror :meth:`FdbGatewayClient.transactional`.

        Example::

            @client.transactional
            async def write(tr: AsyncTransaction, key: Key, value: Value) -> None:
                await tr.set([(key, value)])

            await write(Key(["ns", "k"]), Value(b"v"))
        """

        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            if args and isinstance(args[0], AsyncTransaction):
                return await func(*args, **kwargs)
            retries = 0
            while True:
                tr = await self.start_transaction()
                tr._conflict_retries = retries
                try:
                    result = await func(tr, *args, **kwargs)
                    await tr.commit()
                    return result
                except grpc.RpcError as e:
                    await tr.rollback()
                    if e.code() == grpc.StatusCode.ABORTED:
                        retries += 1
                        continue
                    raise
                except Exception:
                    await tr.rollback()
                    raise

        return wrapper

    async def close(self) -> None:
        await self._channel.close()

    async def __aenter__(self) -> AsyncFdbGatewayClient:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()
