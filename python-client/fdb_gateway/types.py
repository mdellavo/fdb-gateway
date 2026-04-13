from __future__ import annotations

from dataclasses import dataclass

import fdb.tuple as _fdb_tuple


@dataclass
class TransactionMetrics:
    """
    Per-transaction counters returned by :meth:`Transaction.commit` and
    :meth:`AsyncTransaction.commit`.

    All counts reflect activity within a single transaction attempt (the last
    successful one when using :meth:`FdbGatewayClient.transactional`).

    Attributes:
        keys_read:          Total keys passed to :meth:`get` calls.
        keys_written:       Total entries passed to :meth:`set` calls.
        keys_deleted:       Total keys passed to :meth:`delete` calls.
        range_results:      Total key-value pairs yielded by :meth:`get_range`.
        commit_latency_ms:  Duration of the ``Commit`` RPC in milliseconds.
        conflict_retries:   Number of retries before this attempt succeeded
                            (0 unless via :meth:`~FdbGatewayClient.transactional`).
        versionstamp:       The 10-byte committed versionstamp, or ``None`` for
                            read-only transactions (FDB does not assign a commit
                            version to transactions that only read). Always set
                            for write transactions (any call to ``set``,
                            ``delete``, ``clear_range``, or any mutation).
    """

    keys_read: int = 0
    keys_written: int = 0
    keys_deleted: int = 0
    range_results: int = 0
    commit_latency_ms: float = 0.0
    conflict_retries: int = 0
    versionstamp: bytes | None = None


def _strinc(key: bytes) -> bytes:
    """Return the first key that is lexicographically after all keys with *key* as a prefix.

    Equivalent to FDB's ``strinc``: increment the last non-``\\xff`` byte and
    truncate any trailing ``\\xff`` bytes.  Raises ``ValueError`` if all bytes
    are ``\\xff`` (which cannot happen for valid FDB tuple-packed keys).
    """
    buf = bytearray(key)
    i = len(buf) - 1
    while i >= 0 and buf[i] == 0xFF:
        i -= 1
    if i < 0:
        raise ValueError("key must contain at least one byte that is not 0xFF")
    buf[i] += 1
    return bytes(buf[: i + 1])


@dataclass
class MappedKeyValue:
    """
    A single entry returned by :meth:`Transaction.get_mapped_range`.

    Attributes:
        key:         The matched primary key (prefix-stripped).
        value:       The matched primary value.
        begin_range: Actual beginning of the secondary range FDB scanned (prefix-stripped).
        end_range:   Actual end of the secondary range FDB scanned (prefix-stripped).
        mapped:      Key-value pairs from the secondary range scan (keys prefix-stripped).
    """

    key: Key
    value: Value
    begin_range: bytes
    end_range: bytes
    mapped: list[tuple[Key, Value]]


class Key(list):
    """
    A list of FDB-tuple-encodable objects (bytes, str, int, float, bool, UUID, None).

    Serializes to/from FDB tuple-packed bytes, which gives lexicographically
    sortable byte representations suitable for use as FDB keys.

    Supported element types mirror the FDB tuple layer:
        bytes, str, int, float, bool, uuid.UUID, None

    Example:
        Key(["users", 42, "name"]).pack()  # → bytes
        Key.unpack(packed_bytes)           # → Key(["users", 42, "name"])
    """

    def pack(self) -> bytes:
        """Serialize to FDB tuple-packed bytes."""
        return _fdb_tuple.pack(tuple(self))

    @classmethod
    def unpack(cls, data: bytes) -> Key:
        """Deserialize FDB tuple-packed bytes back to a Key."""
        return cls(_fdb_tuple.unpack(data))

    def __repr__(self) -> str:
        return f"Key({list.__repr__(self)})"


class Value:
    """Wraps a raw byte string stored in FDB."""

    __slots__ = ("value",)

    def __init__(self, value: bytes) -> None:
        self.value = value

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Value):
            return self.value == other.value
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.value)

    def __repr__(self) -> str:
        return f"Value({self.value!r})"
