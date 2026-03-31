"""Tests for get_range: pagination, limit, descending order."""

from fdb_gateway import FdbGatewayClient, Key, Value


def _write_range(client: FdbGatewayClient, ns: str, n: int) -> None:
    """Write n keys: (ns, 0), (ns, 1), ..., (ns, n-1)."""
    with client.start_transaction() as tr:
        tr.set([(Key([ns, i]), Value(str(i).encode())) for i in range(n)])


def test_get_range_all(client: FdbGatewayClient, ns: str) -> None:
    _write_range(client, ns, 20)

    with client.start_transaction() as tr:
        # high = (ns, 20) is exclusive so we get exactly 20 results
        rows = list(tr.get_range(Key([ns]), Key([ns, 20])))

    assert len(rows) == 20
    # Keys must be in ascending order
    indices = [k[1] for k, _ in rows]
    assert indices == list(range(20))


def test_get_range_pagination_transparent(client: FdbGatewayClient, ns: str) -> None:
    """50 keys with page_size=10 — caller sees a flat iterator of 50 items."""
    _write_range(client, ns, 50)

    with client.start_transaction() as tr:
        rows = list(tr.get_range(Key([ns]), Key([ns, 50]), page_size=10))

    assert len(rows) == 50


def test_get_range_limit(client: FdbGatewayClient, ns: str) -> None:
    _write_range(client, ns, 20)

    with client.start_transaction() as tr:
        rows = list(tr.get_range(Key([ns]), Key([ns, 20]), limit=5))

    assert len(rows) == 5
    assert [k[1] for k, _ in rows] == list(range(5))


def test_get_range_descending(client: FdbGatewayClient, ns: str) -> None:
    _write_range(client, ns, 10)

    with client.start_transaction() as tr:
        rows = list(tr.get_range(Key([ns]), Key([ns, 10]), descending=True))

    assert len(rows) == 10
    indices = [k[1] for k, _ in rows]
    assert indices == list(range(9, -1, -1)), "expected descending order"


def test_get_range_descending_with_pagination(client: FdbGatewayClient, ns: str) -> None:
    _write_range(client, ns, 30)

    with client.start_transaction() as tr:
        rows = list(tr.get_range(Key([ns]), Key([ns, 30]), descending=True, page_size=7))

    assert len(rows) == 30
    indices = [k[1] for k, _ in rows]
    assert indices == list(range(29, -1, -1))


def test_get_range_empty(client: FdbGatewayClient, ns: str) -> None:
    """A range with no keys yields an empty iterator."""
    with client.start_transaction() as tr:
        rows = list(tr.get_range(Key([ns]), Key([ns, "z"])))
    assert rows == []


def test_get_range_value_correctness(client: FdbGatewayClient, ns: str) -> None:
    """Values returned by get_range match what was written."""
    _write_range(client, ns, 5)

    with client.start_transaction() as tr:
        rows = list(tr.get_range(Key([ns]), Key([ns, 5])))

    for key, val in rows:
        expected_value = str(key[1]).encode()
        assert val.value == expected_value


def test_get_range_exclusive_high(client: FdbGatewayClient, ns: str) -> None:
    """The high boundary is exclusive."""
    _write_range(client, ns, 5)  # keys 0..4

    with client.start_transaction() as tr:
        rows = list(tr.get_range(Key([ns]), Key([ns, 3])))  # should stop before 3

    indices = [k[1] for k, _ in rows]
    assert indices == [0, 1, 2]
    assert 3 not in indices
