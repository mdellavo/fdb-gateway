"""Tests for keyspace prefix support on sync and async transactions."""

import uuid

from fdb_gateway import AsyncFdbGatewayClient, FdbGatewayClient, Key, Value


def test_prefix_set_get(client: FdbGatewayClient) -> None:
    """Keys written in a prefixed transaction are stored under the prefix."""
    ns = uuid.uuid4().hex

    with client.start_transaction(prefix=ns) as tr:
        tr.set([(Key(["name"]), Value(b"Alice"))])

    # Verify via unprefixed transaction — key should be Key([ns, "name"])
    with client.start_transaction() as tr:
        results = tr.get([Key([ns, "name"])])
    assert results[0][1] == Value(b"Alice")

    # Read back through prefixed transaction — key should be Key(["name"])
    with client.start_transaction(prefix=ns) as tr:
        results = tr.get([Key(["name"])])
    assert results[0][0] == Key(["name"])
    assert results[0][1] == Value(b"Alice")


def test_prefix_delete(client: FdbGatewayClient) -> None:
    ns = uuid.uuid4().hex

    with client.start_transaction(prefix=ns) as tr:
        tr.set([(Key(["k"]), Value(b"v"))])

    with client.start_transaction(prefix=ns) as tr:
        tr.delete([Key(["k"])])

    with client.start_transaction(prefix=ns) as tr:
        assert tr.get([Key(["k"])])[0][1] is None


def test_prefix_isolation(client: FdbGatewayClient) -> None:
    """Writes in one keyspace are not visible in another."""
    ns_a = uuid.uuid4().hex
    ns_b = uuid.uuid4().hex

    with client.start_transaction(prefix=ns_a) as tr:
        tr.set([(Key(["k"]), Value(b"from-a"))])

    with client.start_transaction(prefix=ns_b) as tr:
        assert tr.get([Key(["k"])])[0][1] is None


def test_prefix_get_range(client: FdbGatewayClient) -> None:
    """get_range in a prefixed transaction strips the prefix from returned keys."""
    ns = uuid.uuid4().hex

    with client.start_transaction(prefix=ns) as tr:
        tr.set(
            [
                (Key(["a"]), Value(b"1")),
                (Key(["b"]), Value(b"2")),
                (Key(["c"]), Value(b"3")),
            ]
        )

    with client.start_transaction(prefix=ns) as tr:
        rows = list(tr.get_range(Key(["a"]), Key(["c\x00"])))

    assert len(rows) == 3
    assert rows[0] == (Key(["a"]), Value(b"1"))
    assert rows[1] == (Key(["b"]), Value(b"2"))
    assert rows[2] == (Key(["c"]), Value(b"3"))


def test_no_prefix_unchanged(client: FdbGatewayClient, ns: str) -> None:
    """Transactions without a prefix behave exactly as before."""
    with client.start_transaction() as tr:
        tr.set([(Key([ns, "k"]), Value(b"hello"))])

    with client.start_transaction() as tr:
        results = tr.get([Key([ns, "k"])])

    assert results[0][1] == Value(b"hello")


def test_prefix_key_object(client: FdbGatewayClient) -> None:
    """prefix= accepts a Key object as well as a bare string."""
    ns = uuid.uuid4().hex

    with client.start_transaction(prefix=Key([ns, "sub"])) as tr:
        tr.set([(Key(["field"]), Value(b"v"))])

    with client.start_transaction() as tr:
        results = tr.get([Key([ns, "sub", "field"])])
    assert results[0][1] == Value(b"v")


# ── Async variants ───────────────────────────────────────────────────────────


async def test_async_prefix_set_get(async_gateway_address: str) -> None:
    ns = uuid.uuid4().hex

    async with AsyncFdbGatewayClient(async_gateway_address) as client:
        async with await client.start_transaction(prefix=ns) as tr:
            await tr.set([(Key(["name"]), Value(b"Bob"))])

        async with await client.start_transaction() as tr:
            results = await tr.get([Key([ns, "name"])])
        assert results[0][1] == Value(b"Bob")


async def test_async_prefix_get_range(async_gateway_address: str) -> None:
    ns = uuid.uuid4().hex

    async with AsyncFdbGatewayClient(async_gateway_address) as client:
        async with await client.start_transaction(prefix=ns) as tr:
            await tr.set(
                [
                    (Key(["x"]), Value(b"1")),
                    (Key(["y"]), Value(b"2")),
                ]
            )

        async with await client.start_transaction(prefix=ns) as tr:
            rows = [item async for item in tr.get_range(Key(["x"]), Key(["z"]))]

    assert rows == [(Key(["x"]), Value(b"1")), (Key(["y"]), Value(b"2"))]
