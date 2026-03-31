from __future__ import annotations

import fdb.tuple as _fdb_tuple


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
