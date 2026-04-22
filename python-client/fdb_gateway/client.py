from __future__ import annotations

import functools
import time
from collections.abc import Callable
from typing import Any

import grpc

from .auth import _BearerInterceptor
from .pipeline import Pipeline
from .proto import fdb_gateway_pb2 as pb2
from .proto import fdb_gateway_pb2_grpc as pb2_grpc
from .transaction import Transaction
from .types import Key


class FdbGatewayClient:
    """
    Synchronous gRPC client for the FDB Gateway service.

    Usage::

        with FdbGatewayClient("localhost:50051") as c:
            with c.start_transaction() as tr:
                tr.set([(Key(["ns", "k"]), Value(b"hello"))])

    All data operations must be performed within a transaction obtained from
    :meth:`start_transaction` (or via :meth:`transactional`).
    """

    def __init__(
        self,
        address: str = "localhost:50051",
        *,
        credentials: grpc.ChannelCredentials | None = None,
        token: str | None = None,
    ) -> None:
        if credentials is not None:
            channel = grpc.secure_channel(address, credentials, compression=grpc.Compression.Gzip)
        else:
            channel = grpc.insecure_channel(address, compression=grpc.Compression.Gzip)
        if token is not None:
            channel = grpc.intercept_channel(channel, _BearerInterceptor(token))
        self._channel = channel
        self._stub = pb2_grpc.FdbGatewayStub(self._channel)

    def ping(self) -> float:
        """Send a ping and return round-trip latency in seconds."""
        sent_at = time.perf_counter()
        resp = self._stub.Ping(pb2.PingRequest(sent_at=sent_at))
        return time.perf_counter() - resp.sent_at

    def start_transaction(
        self,
        *,
        prefix=None,
        tenant: str | None = None,
        transaction_options: dict | None = None,
    ) -> Transaction:
        """Open a new server-side FDB transaction.

        Pass ``prefix`` to scope all key operations to a keyspace::

            with client.start_transaction(prefix="users") as tr:
                tr.set([(Key([42, "name"]), Value(b"Alice"))])
                # stored as Key(["users", 42, "name"])

        Pass ``tenant`` to open a transaction scoped to an FDB tenant::

            with client.start_transaction(tenant="myapp") as tr:
                tr.set([(Key(["k"]), Value(b"v"))])

        Pass ``transaction_options`` to set FDB transaction option flags::

            with client.start_transaction(transaction_options={
                "causal_read_risky": True,
                "priority_batch": True,
            }) as tr:
                ...

        Supported keys (all optional, bool unless noted):
        ``causal_read_risky``, ``read_your_writes_disable``,
        ``next_write_no_write_conflict_range``, ``access_system_keys``,
        ``read_system_keys``, ``priority_batch``, ``priority_system_immediate``,
        ``snapshot_ryw_enable``, ``snapshot_ryw_disable``,
        ``used_during_commit_protection_disable``, ``lock_aware``,
        ``read_lock_aware``, ``timeout_ms`` (int), ``retry_limit`` (int),
        ``max_retry_delay_ms`` (int), ``size_limit`` (int), ``tags`` (list[str]).
        """
        opts = pb2.TransactionOptions(**transaction_options) if transaction_options else None
        resp = self._stub.BeginTransaction(
            pb2.BeginTransactionRequest(tenant_name=tenant or "", options=opts)
        )
        return Transaction(self._stub, resp.transaction_id, prefix=prefix)

    def watch(self, key: Key, *, tenant: str | None = None) -> None:
        """Block until the given key changes in FDB.

        The gateway registers a watch on the key, commits a short-lived
        transaction to activate it, then delivers a single event when the key
        is set, cleared, or overwritten by any transaction.

        Example::

            import threading
            def on_change():
                client.watch(Key(["counter"]))
                print("counter changed!")
            threading.Thread(target=on_change, daemon=True).start()
        """
        for _ in self._stub.Watch(
            pb2.WatchRequest(key=pb2.Key(packed=key.pack()), tenant_name=tenant or "")
        ):
            return  # first (and only) message signals key changed
        raise RuntimeError("watch stream closed without event")

    def pipeline(self) -> Pipeline:
        """
        Create a :class:`Pipeline` builder for sending multiple commands in one RPC.

        Example::

            results = (
                client.pipeline()
                .set([(Key(["ns", "k"]), Value(b"v"))])
                .get([Key(["ns", "k"])])
                .execute()
            )
        """
        return Pipeline(self._stub)

    def transactional(self, func: Callable) -> Callable:
        """
        Decorator mirroring ``fdb.transactional``.

        The decorated function must accept a :class:`Transaction` as its first
        positional argument. When called:

        - If the first argument is already a :class:`Transaction`, it is passed
          through unchanged (enables composition of ``@transactional`` functions).
        - Otherwise a new transaction is created, committed on success, and
          rolled back on exception.
        - On ``ABORTED`` gRPC status (FDB conflict / retry needed), the whole
          function is re-executed in a fresh transaction.

        Example::

            @client.transactional
            def increment(tr: Transaction, key: Key) -> None:
                result = tr.get([key])
                n = int.from_bytes(result[0][1].value or b"\\x00", "big")
                tr.set([(key, Value((n + 1).to_bytes(8, "big")))])

            increment(Key(["counters", "hits"]))           # new transaction
            increment(existing_tr, Key(["counters", "x"])) # pass-through
        """

        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            if args and isinstance(args[0], Transaction):
                # Already inside a transaction — pass through
                return func(*args, **kwargs)
            retries = 0
            while True:
                tr = self.start_transaction()
                tr._conflict_retries = retries
                try:
                    result = func(tr, *args, **kwargs)
                    tr.commit()
                    return result
                except grpc.RpcError as e:
                    tr.rollback()
                    if e.code() == grpc.StatusCode.ABORTED:
                        retries += 1
                        continue
                    raise
                except Exception:
                    tr.rollback()
                    raise

        return wrapper

    def close(self) -> None:
        self._channel.close()

    def __enter__(self) -> FdbGatewayClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()
