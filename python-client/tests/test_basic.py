"""Tests for get, set, delete, and basic edge cases."""

from fdb_gateway import FdbGatewayClient, Key, Value


def test_set_get(client: FdbGatewayClient, ns: str) -> None:
    with client.start_transaction() as tr:
        tr.set([(Key([ns, "k"]), Value(b"hello"))])

    with client.start_transaction() as tr:
        results = tr.get([Key([ns, "k"])])

    assert results[0][1] is not None
    assert results[0][1].value == b"hello"


def test_get_missing_key_returns_none(client: FdbGatewayClient, ns: str) -> None:
    with client.start_transaction() as tr:
        results = tr.get([Key([ns, "does-not-exist"])])
    assert results[0][1] is None


def test_batch_get(client: FdbGatewayClient, ns: str) -> None:
    with client.start_transaction() as tr:
        tr.set(
            [
                (Key([ns, "a"]), Value(b"1")),
                (Key([ns, "b"]), Value(b"2")),
            ]
        )

    with client.start_transaction() as tr:
        results = tr.get([Key([ns, "a"]), Key([ns, "b"]), Key([ns, "missing"])])

    assert results[0][1].value == b"1"
    assert results[1][1].value == b"2"
    assert results[2][1] is None


def test_delete(client: FdbGatewayClient, ns: str) -> None:
    with client.start_transaction() as tr:
        tr.set([(Key([ns, "k"]), Value(b"v"))])

    with client.start_transaction() as tr:
        tr.delete([Key([ns, "k"])])

    with client.start_transaction() as tr:
        assert tr.get([Key([ns, "k"])])[0][1] is None


def test_overwrite(client: FdbGatewayClient, ns: str) -> None:
    with client.start_transaction() as tr:
        tr.set([(Key([ns, "k"]), Value(b"v1"))])

    with client.start_transaction() as tr:
        tr.set([(Key([ns, "k"]), Value(b"v2"))])

    with client.start_transaction() as tr:
        assert tr.get([Key([ns, "k"])])[0][1].value == b"v2"


def test_key_round_trip(client: FdbGatewayClient, ns: str) -> None:
    """Key components survive a write/read round-trip correctly."""
    original_key = Key([ns, 42, b"binary\x00data", 3.14])

    with client.start_transaction() as tr:
        tr.set([(original_key, Value(b"val"))])

    with client.start_transaction() as tr:
        results = tr.get([original_key])

    returned_key = results[0][0]
    assert returned_key[0] == ns
    assert returned_key[1] == 42
    assert returned_key[2] == b"binary\x00data"
    assert abs(returned_key[3] - 3.14) < 1e-9


def test_delete_nonexistent_key_is_noop(client: FdbGatewayClient, ns: str) -> None:
    """Deleting a key that doesn't exist should not raise."""
    with client.start_transaction() as tr:
        tr.delete([Key([ns, "ghost"])])  # should not raise
