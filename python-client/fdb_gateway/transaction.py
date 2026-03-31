from __future__ import annotations

from collections.abc import Iterator

from .proto import fdb_gateway_pb2 as pb2
from .proto import fdb_gateway_pb2_grpc as pb2_grpc
from .types import Key, Value


class Transaction:
    """
    Proxy for a server-side FDB transaction.

    Supports use as a context manager — commits on clean exit, rolls back
    on exception::

        with client.start_transaction() as tr:
            tr.set([(Key(["ns", "k"]), Value(b"v"))])
        # auto-committed
    """

    def __init__(self, stub: pb2_grpc.FdbGatewayStub, transaction_id: str) -> None:
        self._stub = stub
        self._id = transaction_id
        self._done = False

    def _check(self) -> None:
        if self._done:
            raise RuntimeError("Transaction is already committed or rolled back")

    # ---- Data operations ----

    def get(self, keys: list[Key]) -> list[tuple[Key, Value | None]]:
        """
        Fetch multiple keys in one round-trip.

        Returns a list of (key, value) tuples in the same order as the input.
        A missing key has ``None`` as the value.
        """
        self._check()
        resp = self._stub.Get(
            pb2.GetRequest(
                transaction_id=self._id,
                keys=[pb2.Key(packed=k.pack()) for k in keys],
            )
        )
        return [
            (
                Key.unpack(r.key.packed),
                Value(r.value) if r.HasField("value") else None,
            )
            for r in resp.results
        ]

    def set(self, entries: list[tuple[Key, Value]]) -> None:
        """Write multiple key-value pairs atomically (within this transaction)."""
        self._check()
        self._stub.Set(
            pb2.SetRequest(
                transaction_id=self._id,
                entries=[
                    pb2.KeyValue(key=pb2.Key(packed=k.pack()), value=v.value) for k, v in entries
                ],
            )
        )

    def delete(self, keys: list[Key]) -> None:
        """Delete multiple keys (within this transaction)."""
        self._check()
        self._stub.Delete(
            pb2.DeleteRequest(
                transaction_id=self._id,
                keys=[pb2.Key(packed=k.pack()) for k in keys],
            )
        )

    def get_range(
        self,
        low: Key,
        high: Key,
        limit: int = 0,
        descending: bool = False,
        page_size: int = 1000,
    ) -> Iterator[tuple[Key, Value]]:
        """
        Iterate over a key range [low, high) in the FDB tuple-key space.

        This is a generator that yields ``(Key, Value)`` tuples. Pages are
        streamed from the server transparently — the caller sees a flat
        iterator regardless of how many pages the server sends.

        Args:
            low:        Start key (inclusive).
            high:       End key (exclusive).
            limit:      Maximum total results (0 = no limit).
            descending: If True, iterate from high to low.
            page_size:  Server-side page size hint (0 = server default 1000).
        """
        self._check()
        stream = self._stub.GetRange(
            pb2.GetRangeRequest(
                transaction_id=self._id,
                low=pb2.Key(packed=low.pack()),
                high=pb2.Key(packed=high.pack()),
                limit=limit,
                descending=descending,
                page_size=page_size,
            )
        )
        for page in stream:
            yield from ((Key.unpack(kv.key.packed), Value(kv.value)) for kv in page.results)

    # ---- Lifecycle ----

    def commit(self) -> None:
        """Commit the transaction. Raises RuntimeError if already done."""
        self._check()
        self._done = True
        self._stub.Commit(pb2.CommitRequest(transaction_id=self._id))

    def rollback(self) -> None:
        """Abort the transaction. Safe to call even if already committed/rolled back."""
        if not self._done:
            self._done = True
            self._stub.Rollback(pb2.RollbackRequest(transaction_id=self._id))

    # ---- Context manager ----

    def __enter__(self) -> Transaction:
        return self

    def __exit__(
        self,
        exc_type: type | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> bool:
        if exc_type is None:
            self.commit()
        else:
            self.rollback()
        return False  # never suppress exceptions
