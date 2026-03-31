from __future__ import annotations

from collections.abc import AsyncIterator

from .proto import fdb_gateway_pb2 as pb2
from .proto import fdb_gateway_pb2_grpc as pb2_grpc
from .types import Key, Value


class AsyncTransaction:
    """
    Async proxy for a server-side FDB transaction.

    Supports use as an async context manager — commits on clean exit, rolls
    back on exception::

        async with client.start_transaction() as tr:
            await tr.set([(Key(["ns", "k"]), Value(b"v"))])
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

    async def get(self, keys: list[Key]) -> list[tuple[Key, Value | None]]:
        self._check()
        resp = await self._stub.Get(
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

    async def set(self, entries: list[tuple[Key, Value]]) -> None:
        self._check()
        await self._stub.Set(
            pb2.SetRequest(
                transaction_id=self._id,
                entries=[
                    pb2.KeyValue(key=pb2.Key(packed=k.pack()), value=v.value) for k, v in entries
                ],
            )
        )

    async def delete(self, keys: list[Key]) -> None:
        self._check()
        await self._stub.Delete(
            pb2.DeleteRequest(
                transaction_id=self._id,
                keys=[pb2.Key(packed=k.pack()) for k in keys],
            )
        )

    async def get_range(
        self,
        low: Key,
        high: Key,
        limit: int = 0,
        descending: bool = False,
        page_size: int = 1000,
    ) -> AsyncIterator[tuple[Key, Value]]:
        """
        Async generator that yields (Key, Value) tuples across all stream pages.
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
        async for page in stream:
            for kv in page.results:
                yield Key.unpack(kv.key.packed), Value(kv.value)

    # ---- Lifecycle ----

    async def commit(self) -> None:
        self._check()
        self._done = True
        await self._stub.Commit(pb2.CommitRequest(transaction_id=self._id))

    async def rollback(self) -> None:
        if not self._done:
            self._done = True
            await self._stub.Rollback(pb2.RollbackRequest(transaction_id=self._id))

    # ---- Async context manager ----

    async def __aenter__(self) -> AsyncTransaction:
        return self

    async def __aexit__(
        self,
        exc_type: type | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> bool:
        if exc_type is None:
            await self.commit()
        else:
            await self.rollback()
        return False
