from __future__ import annotations

import uuid as _uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any

import fdb.tuple as _fdb_tuple

# Types natively supported by the FDB tuple layer — used by Key.pack to decide
# which elements need the default= encoder applied.
_FDB_NATIVE = (bytes, str, int, float, bool, type(None), _uuid.UUID)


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

    A ``default`` encoder can be provided to handle custom types — analogous to
    the ``default=`` argument of :func:`json.dumps`.  For each element that is
    not a natively-supported FDB tuple type, ``default(element)`` is called and
    its return value (which must be a native type) is used instead.

    Example:
        Key(["users", 42, "name"]).pack()  # → bytes
        Key.unpack(packed_bytes)           # → Key(["users", 42, "name"])

        import datetime
        Key(["events", datetime.date.today()],
            default=lambda d: d.isoformat()).pack()
    """

    def __init__(
        self,
        items: Iterable = (),
        *,
        default: Callable[[Any], Any] | None = None,
    ) -> None:
        super().__init__(items)
        self._default = default

    def pack(self) -> bytes:
        """Serialize to FDB tuple-packed bytes.

        If a ``default`` encoder was supplied at construction, it is called for
        each element that is not a natively FDB-tuple-encodable type.
        """
        if self._default is None:
            return _fdb_tuple.pack(tuple(self))
        return _fdb_tuple.pack(
            tuple(item if isinstance(item, _FDB_NATIVE) else self._default(item) for item in self)
        )

    @classmethod
    def unpack(cls, data: bytes) -> Key:
        """Deserialize FDB tuple-packed bytes back to a Key."""
        return cls(_fdb_tuple.unpack(data))

    def __repr__(self) -> str:
        return f"Key({list.__repr__(self)})"


class Value:
    """Wraps a raw byte string stored in FDB.

    A ``default`` encoder can be provided to handle custom types — analogous to
    the ``default=`` argument of :func:`json.dumps`.  When *value* is not
    already ``bytes``, ``default(value)`` is called and its return value (which
    must be ``bytes``) is stored.

    Example::

        import datetime
        v = Value(datetime.datetime.now(),
                  default=lambda dt: dt.isoformat().encode())
    """

    __slots__ = ("value",)

    def __init__(
        self,
        value: bytes | Any,
        *,
        default: Callable[[Any], bytes] | None = None,
    ) -> None:
        if isinstance(value, bytes):
            self.value = value
        elif default is not None:
            result = default(value)
            if not isinstance(result, bytes):
                raise TypeError(f"default() must return bytes, got {type(result).__name__}")
            self.value = result
        else:
            raise TypeError(
                f"Value requires bytes, got {type(value).__name__}."
                " Provide a default= encoder for custom types."
            )

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Value):
            return self.value == other.value
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.value)

    def __repr__(self) -> str:
        return f"Value({self.value!r})"
