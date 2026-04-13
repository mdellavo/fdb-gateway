from __future__ import annotations

import time
from collections.abc import Iterator

from .proto import fdb_gateway_pb2 as pb2
from .proto import fdb_gateway_pb2_grpc as pb2_grpc
from .types import Key, MappedKeyValue, TransactionMetrics, Value, _strinc


class Transaction:
    """
    Proxy for a server-side FDB transaction.

    Obtain via :meth:`FdbGatewayClient.start_transaction`. The gateway holds
    the underlying FDB transaction; this object carries only the UUID used to
    reference it.

    Supports use as a context manager — commits on clean exit, rolls back
    on exception::

        with client.start_transaction() as tr:
            tr.set([(Key(["ns", "k"]), Value(b"v"))])
        # auto-committed

    **Keyspace prefixes**

    Pass ``prefix`` to scope all key operations to a namespace. Every key sent
    to the server is prepended with the prefix bytes, and the prefix is stripped
    from every key returned — so application code works with prefix-relative
    keys throughout::

        with client.start_transaction(prefix="users") as tr:
            tr.set([(Key([42, "name"]), Value(b"Alice"))])
            # stored as Key(["users", 42, "name"])

            results = tr.get([Key([42, "name"])])
            # results[0][0] == Key([42, "name"])  ← prefix stripped

            for key, val in tr.get_range(Key([42]), Key([43])):
                print(key)  # Key([42, "name"]), Key([42, "age"]), ...

    ``prefix`` can be any FDB-tuple-encodable value (``str``, ``int``,
    ``bytes``) or a :class:`Key` for multi-element prefixes::

        with client.start_transaction(prefix=Key(["app", "v2"])) as tr:
            tr.set([(Key(["counter"]), Value(b"\\x01"))])
            # stored as Key(["app", "v2", "counter"])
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

    def get(
        self,
        keys: list[Key],
        *,
        snapshot: bool = False,
    ) -> list[tuple[Key, Value | None]]:
        """
        Fetch multiple keys in one round-trip.

        Returns a list of ``(key, value)`` tuples in the same order as the
        input. A missing key has ``None`` as the value.

        When a keyspace prefix is set, keys are sent to the server with the
        prefix prepended, and returned keys have the prefix stripped.

        Args:
            keys:     Keys to look up.
            snapshot: When ``True``, the read is not tracked in the
                      transaction's read conflict range — concurrent writes
                      to these keys will not cause an ``ABORTED`` conflict.
        """
        self._check()
        resp = self._stub.Get(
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

    def set(self, entries: list[tuple[Key, Value]]) -> None:
        """Write multiple key-value pairs atomically (within this transaction)."""
        self._check()
        self._stub.Set(
            pb2.SetRequest(
                transaction_id=self._id,
                entries=[
                    pb2.KeyValue(key=pb2.Key(packed=self._full_key(k).pack()), value=v.value)
                    for k, v in entries
                ],
            )
        )
        self._keys_written += len(entries)

    def delete(self, keys: list[Key]) -> None:
        """Delete multiple keys (within this transaction)."""
        self._check()
        self._stub.Delete(
            pb2.DeleteRequest(
                transaction_id=self._id,
                keys=[pb2.Key(packed=self._full_key(k).pack()) for k in keys],
            )
        )
        self._keys_deleted += len(keys)

    # ── Atomic mutations ──────────────────────────────────────────────────────

    def _mutate(self, mutation_type: int, key: Key, param: bytes) -> None:
        self._check()
        self._stub.Mutate(
            pb2.MutateRequest(
                transaction_id=self._id,
                mutation_type=mutation_type,
                key=pb2.Key(packed=self._full_key(key).pack()),
                param=param,
            )
        )

    def add(self, key: Key, delta: int) -> None:
        """Atomically add *delta* to the 8-byte little-endian integer at *key*.

        If *key* does not exist it is treated as zero.  Use a negative *delta*
        to decrement.
        """
        self._mutate(1, key, delta.to_bytes(8, "little", signed=True))

    def bit_and(self, key: Key, mask: bytes | Value) -> None:
        """Atomically bitwise-AND the value at *key* with *mask*."""
        self._mutate(2, key, mask.value if isinstance(mask, Value) else bytes(mask))

    def bit_or(self, key: Key, operand: bytes | Value) -> None:
        """Atomically bitwise-OR the value at *key* with *operand*."""
        self._mutate(3, key, operand.value if isinstance(operand, Value) else bytes(operand))

    def bit_xor(self, key: Key, operand: bytes | Value) -> None:
        """Atomically bitwise-XOR the value at *key* with *operand*."""
        self._mutate(4, key, operand.value if isinstance(operand, Value) else bytes(operand))

    def append_if_fits(self, key: Key, suffix: bytes | Value) -> None:
        """Atomically append *suffix* to the value at *key* if the result fits."""
        self._mutate(5, key, suffix.value if isinstance(suffix, Value) else bytes(suffix))

    def atomic_max(self, key: Key, candidate: bytes | Value) -> None:
        """Atomically set *key* to the lexicographic max of its value and *candidate*."""
        self._mutate(6, key, candidate.value if isinstance(candidate, Value) else bytes(candidate))

    def atomic_min(self, key: Key, candidate: bytes | Value) -> None:
        """Atomically set *key* to the lexicographic min of its value and *candidate*."""
        self._mutate(7, key, candidate.value if isinstance(candidate, Value) else bytes(candidate))

    def set_versionstamped_key(self, key: Key, value: bytes | Value) -> None:
        """Set *key* (which contains a 10-byte versionstamp placeholder) to *value*.

        The key must contain 10 zero bytes as a placeholder followed by a
        4-byte little-endian offset indicating the placeholder position.
        FDB fills in the actual versionstamp at commit time.
        """
        self._mutate(8, key, value.value if isinstance(value, Value) else bytes(value))

    def set_versionstamped_value(self, key: Key, value: bytes | Value) -> None:
        """Set *key* to *value* (which contains a 10-byte versionstamp placeholder).

        The value must contain 10 zero bytes as a placeholder followed by a
        4-byte little-endian offset.  FDB fills in the versionstamp at commit.
        """
        self._mutate(9, key, value.value if isinstance(value, Value) else bytes(value))

    def byte_max(self, key: Key, candidate: bytes | Value) -> None:
        """Atomically set *key* to the byte-wise max of its value and *candidate*."""
        self._mutate(11, key, candidate.value if isinstance(candidate, Value) else bytes(candidate))

    def byte_min(self, key: Key, candidate: bytes | Value) -> None:
        """Atomically set *key* to the byte-wise min of its value and *candidate*."""
        self._mutate(10, key, candidate.value if isinstance(candidate, Value) else bytes(candidate))

    def compare_and_clear(self, key: Key, expected: bytes | Value) -> None:
        """Clear *key* if its current value equals *expected*; otherwise no-op."""
        self._mutate(12, key, expected.value if isinstance(expected, Value) else bytes(expected))

    def clear_range(self, low: Key, high: Key) -> None:
        """Atomically delete all keys in the range ``[low, high)``.

        More efficient than fetching and deleting individual keys — the server
        issues a single FDB ``clear_range`` call.  ``low`` is inclusive;
        ``high`` is exclusive.
        """
        self._check()
        self._stub.ClearRange(
            pb2.ClearRangeRequest(
                transaction_id=self._id,
                low=pb2.Key(packed=self._full_key(low).pack()),
                high=pb2.Key(packed=self._full_key(high).pack()),
            )
        )

    def clear_range_prefix(self, prefix: Key) -> None:
        """Atomically delete all keys that share the tuple prefix *prefix*.

        Equivalent to ``clear_range(prefix, strinc(prefix))`` where
        ``strinc`` computes the first key lexicographically beyond all keys
        with *prefix* as a byte prefix.
        """
        self._check()
        low_bytes = self._full_key(prefix).pack()
        high_bytes = _strinc(low_bytes)
        self._stub.ClearRange(
            pb2.ClearRangeRequest(
                transaction_id=self._id,
                low=pb2.Key(packed=low_bytes),
                high=pb2.Key(packed=high_bytes),
            )
        )

    def get_range(
        self,
        low: Key,
        high: Key,
        limit: int = 0,
        descending: bool = False,
        page_size: int = 1000,
        *,
        snapshot: bool = False,
    ) -> Iterator[tuple[Key, Value]]:
        """
        Iterate over a key range [low, high) in the FDB tuple-key space.

        This is a generator that yields ``(Key, Value)`` tuples. Pages are
        streamed from the server transparently — the caller sees a flat
        iterator regardless of how many pages the server sends.

        Args:
            low:        Start key (inclusive). Prefix-relative when a keyspace prefix is set.
            high:       End key (exclusive). Prefix-relative when a keyspace prefix is set.
            limit:      Maximum total results (0 = no limit).
            descending: If True, iterate from high to low.
            page_size:  Server-side page size hint (0 = server default 1000).

        When a keyspace prefix is set, ``low`` and ``high`` are sent to the
        server with the prefix prepended, and yielded keys have the prefix
        stripped.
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
        for page in stream:
            for kv in page.results:
                self._range_results += 1
                yield self._strip_prefix(Key.unpack(kv.key.packed)), Value(kv.value)

    def get_range_prefix(
        self,
        prefix: Key,
        limit: int = 0,
        descending: bool = False,
        page_size: int = 1000,
        *,
        snapshot: bool = False,
    ) -> Iterator[tuple[Key, Value]]:
        """Iterate over all keys that share the tuple prefix *prefix*.

        Equivalent to ``get_range(prefix, strinc(prefix), ...)`` — yields
        every key whose packed bytes begin with ``prefix.pack()``.  Prefix
        stripping and keyspace-prefix scoping are applied the same way as
        :meth:`get_range`.

        Args:
            prefix:     The tuple prefix to scan under.
            limit:      Maximum total results (0 = no limit).
            descending: If ``True``, iterate from high to low.
            page_size:  Server-side page size hint.
            snapshot:   When ``True``, skip read-conflict tracking.
        """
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
        for page in stream:
            for kv in page.results:
                self._range_results += 1
                yield self._strip_prefix(Key.unpack(kv.key.packed)), Value(kv.value)

    def get_mapped_range(
        self,
        low: Key,
        high: Key,
        mapper: bytes,
        limit: int = 0,
        descending: bool = False,
        page_size: int = 1000,
        *,
        snapshot: bool = False,
    ) -> Iterator[MappedKeyValue]:
        """Scan a primary range and, for each matched key, apply *mapper* to fetch a secondary
        range.

        This is a generator that yields :class:`MappedKeyValue` instances.

        Args:
            low:        Start key (inclusive).
            high:       End key (exclusive).
            mapper:     FDB-tuple-encoded mapper bytes using ``{K[N]}`` / ``{...}`` placeholders.
            limit:      Maximum total primary results (0 = no limit).
            descending: If True, iterate from high to low.
            page_size:  Server-side page size hint (0 = server default 1000).
            snapshot:   When True, skip read-conflict tracking.
        """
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
        for page in stream:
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

    def get_read_version(self) -> int:
        """Return the read version for this transaction, fetching from the sequencer if needed."""
        self._check()
        resp = self._stub.GetReadVersion(pb2.GetReadVersionRequest(transaction_id=self._id))
        return resp.version

    def set_read_version(self, version: int) -> None:
        """Pin this transaction to *version*, bypassing the FDB sequencer."""
        self._check()
        self._stub.SetReadVersion(
            pb2.SetReadVersionRequest(transaction_id=self._id, version=version)
        )

    # ---- Lifecycle ----

    def commit(self) -> TransactionMetrics:
        """Commit the transaction.

        Returns :class:`~fdb_gateway.types.TransactionMetrics` with per-transaction
        read/write counts and commit latency. ``conflict_retries`` is non-zero
        only when this transaction was obtained via
        :meth:`FdbGatewayClient.transactional`.

        Raises :class:`RuntimeError` if the transaction was already committed or
        rolled back.
        """
        self._check()
        self._done = True
        start = time.monotonic()
        resp = self._stub.Commit(pb2.CommitRequest(transaction_id=self._id))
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
