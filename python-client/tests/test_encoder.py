"""Unit tests for the default= encoder facility on Key and Value."""

import datetime
import uuid

import pytest
from fdb_gateway import Key, Value


class _MyDate:
    def __init__(self, d: datetime.date) -> None:
        self.d = d


def _date_encoder(obj: object) -> str:
    if isinstance(obj, _MyDate):
        return obj.d.isoformat()
    raise TypeError(f"Cannot encode {type(obj).__name__}")


class TestValueEncoder:
    def test_bytes_passthrough(self) -> None:
        v = Value(b"hello")
        assert v.value == b"hello"

    def test_default_called_for_custom_type(self) -> None:
        dt = datetime.datetime(2024, 1, 15, 12, 0, 0)
        v = Value(dt, default=lambda d: d.isoformat().encode())
        assert v.value == b"2024-01-15T12:00:00"

    def test_default_not_called_for_bytes(self) -> None:
        called = []
        v = Value(b"raw", default=lambda x: (called.append(x), b"")[1])
        assert v.value == b"raw"
        assert called == []

    def test_default_returning_non_bytes_raises(self) -> None:
        with pytest.raises(TypeError, match="must return bytes"):
            Value(42, default=lambda n: str(n))  # returns str, not bytes

    def test_no_default_for_non_bytes_raises(self) -> None:
        with pytest.raises(TypeError, match="Provide a default= encoder"):
            Value(42)


class TestKeyEncoder:
    def test_native_types_pack_without_default(self) -> None:
        k = Key(["users", 42, b"bin", True, None, 3.14, uuid.UUID(int=0)])
        assert isinstance(k.pack(), bytes)

    def test_default_called_for_custom_type(self) -> None:
        date = _MyDate(datetime.date(2024, 6, 1))
        k = Key(["events", date], default=_date_encoder)
        packed = k.pack()
        unpacked = Key.unpack(packed)
        assert unpacked[0] == "events"
        assert unpacked[1] == "2024-06-01"

    def test_default_not_called_for_native_types(self) -> None:
        called: list[object] = []

        def encoder(obj: object) -> object:
            called.append(obj)
            return str(obj)

        Key(["a", 1, b"b"], default=encoder).pack()
        assert called == []

    def test_mixed_native_and_custom(self) -> None:
        date = _MyDate(datetime.date(2024, 1, 1))
        k = Key(["ns", 99, date, "suffix"], default=_date_encoder)
        packed = k.pack()
        unpacked = Key.unpack(packed)
        assert unpacked == ["ns", 99, "2024-01-01", "suffix"]

    def test_no_default_with_custom_type_raises(self) -> None:
        k = Key([_MyDate(datetime.date.today())])
        with pytest.raises(Exception):
            k.pack()

    def test_key_without_default_unchanged(self) -> None:
        original = Key(["x", 1])
        assert original._default is None
