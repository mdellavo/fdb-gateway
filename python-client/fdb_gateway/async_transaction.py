from __future__ import annotations

import time
from collections.abc import AsyncIterator

from .proto import fdb_gateway_pb2 as pb2
from .proto import fdb_gateway_pb2_grpc as pb2_grpc
from .types import Key, MappedKeyValue, TransactionMetrics, Value, _strinc


class AsyncTransaction:
    """
    Async proxy for a server-side FDB transaction.

    Obtain via :meth:`AsyncFdbGatewayClient.start_transaction`. The gateway
    holds the underlying FDB transaction; this object carries only the UUID
    used to reference it.

    Supports use as an async context manager — commits on clean exit, rolls
    back on exception::

        async with await client.start_transaction() as tr:
            await tr.set([(Key(["ns", "k"]), Value(b"v"))])
        # auto-committed

    **Keyspace prefixes**

    Pass ``prefix`` to scope all key operations to a namespace. Every key sent
    to the server is prepended with the prefix bytes, and the prefix is stripped
    from every key returned::

        async with await client.start_transaction(prefix="users") as tr:
            await tr.set([(Key([42, "name"]), Value(b"Alice"))])
            # stored as Key(["users", 42, "name"])

            async for key, val in tr.get_range(Key([42]), Key([43])):
                print(key)  # Key([42, "name"]), Key([42, "age"]), ...
    """

    def __init__(
        self,
        stub: pb2_grpc.FdbGatewayStub,
        transaction_id: str,
        *,
        prefix: Key | str | bytes | int | None = None,
    ) -> None:
        self._stub = stub
        self._id = transaction_id
        self._done = False
        if prefix is None:
            self._prefix: Key | None = None
        elif isinstance(prefix, Key):
            self._prefix = prefix
        else:
            self._prefix = Key([prefix])
        self._keys_read = 0
        self._keys_written = 0
        self._keys_deleted = 0
        self._range_results = 0
        self._conflict_retries = 0

    def _full_key(self, k: Key) -> Key:
        return Key([*self._prefix, *k]) if self._prefix is not None else k

    def _strip_prefix(self, k: Key) -> Key:
        return Key(k[len(self._prefix) :]) if self._prefix is not None else k

    def _check(self) -> None:
        if self._done:
            raise RuntimeError("Transaction is already committed or rolled back")

    # ---- Data operations ----

    async def get(
        self,
        keys: list[Key],
        *,
        snapshot: bool = False,
    ) -> list[tuple[Key, Value | None]]:
        self._check()
        resp = await self._stub.Get(
            pb2.GetRequest(
                transaction_id=self._id,
                keys=[pb2.Key(packed=self._full_key(k).pack()) for k in keys],
                snapshot=snapshot,
            )
        )
        self._keys_read += len(keys)
        return [
            (
                self._strip_prefix(Key.unpack(r.key.packed)),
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
                    pb2.KeyValue(key=pb2.Key(packed=self._full_key(k).pack()), value=v.value)
                    for k, v in entries
                ],
            )
        )
        self._keys_written += len(entries)

    async def delete(self, keys: list[Key]) -> None:
        self._check()
        await self._stub.Delete(
            pb2.DeleteRequest(
                transaction_id=self._id,
                keys=[pb2.Key(packed=self._full_key(k).pack()) for k in keys],
            )
        )
        self._keys_deleted += len(keys)

    # ── Atomic mutations ──────────────────────────────────────────────────────

    async def _mutate(self, mutation_type: int, key: Key, param: bytes) -> None:
        self._check()
        await self._stub.Mutate(
            pb2.MutateRequest(
                transaction_id=self._id,
                mutation_type=mutation_type,
                key=pb2.Key(packed=self._full_key(key).pack()),
                param=param,
            )
        )

    async def add(self, key: Key, delta: int) -> None:
        """Atomically add *delta* to the 8-byte little-endian integer at *key*."""
        await self._mutate(1, key, delta.to_bytes(8, "little", signed=True))

    async def bit_and(self, key: Key, mask: bytes | Value) -> None:
        """Atomically bitwise-AND the value at *key* with *mask*."""
        await self._mutate(2, key, mask.value if isinstance(mask, Value) else bytes(mask))

    async def bit_or(self, key: Key, operand: bytes | Value) -> None:
        """Atomically bitwise-OR the value at *key* with *operand*."""
        await self._mutate(3, key, operand.value if isinstance(operand, Value) else bytes(operand))

    async def bit_xor(self, key: Key, operand: bytes | Value) -> None:
        """Atomically bitwise-XOR the value at *key* with *operand*."""
        await self._mutate(4, key, operand.value if isinstance(operand, Value) else bytes(operand))

    async def append_if_fits(self, key: Key, suffix: bytes | Value) -> None:
        """Atomically append *suffix* to the value at *key* if it fits."""
        await self._mutate(5, key, suffix.value if isinstance(suffix, Value) else bytes(suffix))

    async def atomic_max(self, key: Key, candidate: bytes | Value) -> None:
        """Atomically set *key* to the lex max of its value and *candidate*."""
        await self._mutate(
            6, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    async def atomic_min(self, key: Key, candidate: bytes | Value) -> None:
        """Atomically set *key* to the lex min of its value and *candidate*."""
        await self._mutate(
            7, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    async def set_versionstamped_key(self, key: Key, value: bytes | Value) -> None:
        """Set *key* (containing a versionstamp placeholder) to *value*."""
        await self._mutate(8, key, value.value if isinstance(value, Value) else bytes(value))

    async def set_versionstamped_value(self, key: Key, value: bytes | Value) -> None:
        """Set *key* to *value* (which contains a versionstamp placeholder)."""
        await self._mutate(9, key, value.value if isinstance(value, Value) else bytes(value))

    async def byte_max(self, key: Key, candidate: bytes | Value) -> None:
        """Atomically set *key* to the byte-wise max of its value and *candidate*."""
        await self._mutate(
            11, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    async def byte_min(self, key: Key, candidate: bytes | Value) -> None:
        """Atomically set *key* to the byte-wise min of its value and *candidate*."""
        await self._mutate(
            10, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    async def compare_and_clear(self, key: Key, expected: bytes | Value) -> None:
        """Clear *key* if its current value equals *expected*; otherwise no-op."""
        await self._mutate(
            12, key, expected.value if isinstance(expected, Value) else bytes(expected)
        )

    async def clear_range(self, low: Key, high: Key) -> None:
        """Atomically delete all keys in ``[low, high)``."""
        self._check()
        await self._stub.ClearRange(
            pb2.ClearRangeRequest(
                transaction_id=self._id,
                low=pb2.Key(packed=self._full_key(low).pack()),
                high=pb2.Key(packed=self._full_key(high).pack()),
            )
        )

    async def clear_range_prefix(self, prefix: Key) -> None:
        """Atomically delete all keys that share the tuple prefix *prefix*."""
        self._check()
        low_bytes = self._full_key(prefix).pack()
        high_bytes = _strinc(low_bytes)
        await self._stub.ClearRange(
            pb2.ClearRangeRequest(
                transaction_id=self._id,
                low=pb2.Key(packed=low_bytes),
                high=pb2.Key(packed=high_bytes),
            )
        )

    async def get_range(
        self,
        low: Key,
        high: Key,
        limit: int = 0,
        descending: bool = False,
        page_size: int = 1000,
        *,
        snapshot: bool = False,
    ) -> AsyncIterator[tuple[Key, Value]]:
        """
        Async generator that yields (Key, Value) tuples across all stream pages.
        """
        self._check()
        stream = self._stub.GetRange(
            pb2.GetRangeRequest(
                transaction_id=self._id,
                low=pb2.Key(packed=self._full_key(low).pack()),
                high=pb2.Key(packed=self._full_key(high).pack()),
                limit=limit,
                descending=descending,
                page_size=page_size,
                snapshot=snapshot,
            )
        )
        async for page in stream:
            for kv in page.results:
                self._range_results += 1
                yield self._strip_prefix(Key.unpack(kv.key.packed)), Value(kv.value)

    async def get_range_prefix(
        self,
        prefix: Key,
        limit: int = 0,
        descending: bool = False,
        page_size: int = 1000,
        *,
        snapshot: bool = False,
    ) -> AsyncIterator[tuple[Key, Value]]:
        """Async generator yielding all keys that share the tuple prefix *prefix*."""
        self._check()
        low_bytes = self._full_key(prefix).pack()
        high_bytes = _strinc(low_bytes)
        stream = self._stub.GetRange(
            pb2.GetRangeRequest(
                transaction_id=self._id,
                low=pb2.Key(packed=low_bytes),
                high=pb2.Key(packed=high_bytes),
                limit=limit,
                descending=descending,
                page_size=page_size,
                snapshot=snapshot,
            )
        )
        async for page in stream:
            for kv in page.results:
                self._range_results += 1
                yield self._strip_prefix(Key.unpack(kv.key.packed)), Value(kv.value)

    async def get_mapped_range(
        self,
        low: Key,
        high: Key,
        mapper: bytes,
        limit: int = 0,
        descending: bool = False,
        page_size: int = 1000,
        *,
        snapshot: bool = False,
    ) -> AsyncIterator[MappedKeyValue]:
        """Async generator yielding :class:`MappedKeyValue` entries from a mapped range scan."""
        self._check()
        stream = self._stub.GetMappedRange(
            pb2.GetMappedRangeRequest(
                transaction_id=self._id,
                low=pb2.Key(packed=self._full_key(low).pack()),
                high=pb2.Key(packed=self._full_key(high).pack()),
                mapper=mapper,
                limit=limit,
                descending=descending,
                page_size=page_size,
                snapshot=snapshot,
            )
        )
        pfx_len = len(self._prefix.pack()) if self._prefix is not None else 0
        async for page in stream:
            for mkv in page.results:
                key = self._strip_prefix(Key.unpack(mkv.key.packed))
                value = Value(mkv.value)
                begin_range = mkv.begin_range.packed[pfx_len:]
                end_range = mkv.end_range.packed[pfx_len:]
                mapped = [
                    (self._strip_prefix(Key.unpack(kv.key.packed)), Value(kv.value))
                    for kv in mkv.mapped
                ]
                yield MappedKeyValue(
                    key=key,
                    value=value,
                    begin_range=begin_range,
                    end_range=end_range,
                    mapped=mapped,
                )

    # ---- Read-version pinning ----

    async def get_read_version(self) -> int:
        """Return the read version for this transaction, fetching from the sequencer if needed."""
        self._check()
        resp = await self._stub.GetReadVersion(pb2.GetReadVersionRequest(transaction_id=self._id))
        return resp.version

    async def set_read_version(self, version: int) -> None:
        """Pin this transaction to *version*, bypassing the FDB sequencer."""
        self._check()
        await self._stub.SetReadVersion(
            pb2.SetReadVersionRequest(transaction_id=self._id, version=version)
        )

    # ---- Lifecycle ----

    async def commit(self) -> TransactionMetrics:
        """Commit the transaction.

        Returns :class:`~fdb_gateway.types.TransactionMetrics` with per-transaction
        read/write counts and commit latency. ``conflict_retries`` is non-zero
        only when this transaction was obtained via
        :meth:`AsyncFdbGatewayClient.transactional`.
        """
        self._check()
        self._done = True
        start = time.monotonic()
        resp = await self._stub.Commit(pb2.CommitRequest(transaction_id=self._id))
        latency_ms = (time.monotonic() - start) * 1000.0
        versionstamp = bytes(resp.versionstamp) if resp.versionstamp else None
        return TransactionMetrics(
            keys_read=self._keys_read,
            keys_written=self._keys_written,
            keys_deleted=self._keys_deleted,
            range_results=self._range_results,
            commit_latency_ms=latency_ms,
            conflict_retries=self._conflict_retries,
            versionstamp=versionstamp,
        )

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
