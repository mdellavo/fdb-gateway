"""Tests for snapshot reads (get/get_range with snapshot=True)."""

import uuid

import pytest
from fdb_gateway import FdbGatewayClient, Key, Value
from fdb_gateway.async_client import AsyncFdbGatewayClient
from fdb_gateway.pipeline import PipelineGetRangeResult, PipelineGetResult


@pytest.fixture
async def async_client(async_gateway_address: str):
    async with AsyncFdbGatewayClient(async_gateway_address) as c:
        yield c


@pytest.fixture
async def async_ns() -> str:
    return uuid.uuid4().hex


# ── Sync snapshot tests ───────────────────────────────────────────────────────


def test_snapshot_get_returns_value(client: FdbGatewayClient, ns: str) -> None:
    """Snapshot get returns the correct value for an existing key."""
    tr = client.start_transaction()
    tr.set([(Key([ns, "k"]), Value(b"hello"))])
    tr.commit()

    tr = client.start_transaction()
    results = tr.get([Key([ns, "k"])], snapshot=True)
    tr.commit()

    assert len(results) == 1
    key, val = results[0]
    assert val == Value(b"hello")


def test_snapshot_get_missing_key(client: FdbGatewayClient, ns: str) -> None:
    """Snapshot get returns None for a missing key."""
    tr = client.start_transaction()
    results = tr.get([Key([ns, "missing"])], snapshot=True)
    tr.commit()

    assert results[0][1] is None


def test_snapshot_get_default_unchanged(client: FdbGatewayClient, ns: str) -> None:
    """get() without snapshot= still works (default behavior unchanged)."""
    tr = client.start_transaction()
    tr.set([(Key([ns, "k"]), Value(b"v"))])
    tr.commit()

    tr = client.start_transaction()
    results = tr.get([Key([ns, "k"])])
    tr.commit()

    assert results[0][1] == Value(b"v")


def test_snapshot_get_range_returns_values(client: FdbGatewayClient, ns: str) -> None:
    """Snapshot get_range returns correct key-value pairs."""
    tr = client.start_transaction()
    tr.set(
        [
            (Key([ns, "a"]), Value(b"1")),
            (Key([ns, "b"]), Value(b"2")),
            (Key([ns, "c"]), Value(b"3")),
        ]
    )
    tr.commit()

    tr = client.start_transaction()
    results = list(tr.get_range(Key([ns, "a"]), Key([ns, "c\x00"]), snapshot=True))
    tr.commit()

    assert len(results) == 3
    assert results[0] == (Key([ns, "a"]), Value(b"1"))
    assert results[1] == (Key([ns, "b"]), Value(b"2"))
    assert results[2] == (Key([ns, "c"]), Value(b"3"))


def test_pipeline_snapshot_get(client: FdbGatewayClient, ns: str) -> None:
    """Pipeline get with snapshot=True returns values."""
    tr = client.start_transaction()
    tr.set([(Key([ns, "k"]), Value(b"pipeline-val"))])
    tr.commit()

    results = client.pipeline().get([Key([ns, "k"])], snapshot=True).execute()

    assert len(results) == 2  # get + implicit commit
    get_result = results[0]
    assert isinstance(get_result, PipelineGetResult)
    assert get_result.results[0][1] == Value(b"pipeline-val")


def test_pipeline_snapshot_get_range(client: FdbGatewayClient, ns: str) -> None:
    """Pipeline get_range with snapshot=True returns values."""
    tr = client.start_transaction()
    tr.set(
        [
            (Key([ns, "x"]), Value(b"1")),
            (Key([ns, "y"]), Value(b"2")),
        ]
    )
    tr.commit()

    results = (
        client.pipeline().get_range(Key([ns, "x"]), Key([ns, "y\x00"]), snapshot=True).execute()
    )

    assert len(results) == 2  # get_range + implicit commit
    gr = results[0]
    assert isinstance(gr, PipelineGetRangeResult)
    assert len(gr.results) == 2


# ── Async snapshot tests ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_async_snapshot_get(async_client: AsyncFdbGatewayClient, async_ns: str) -> None:
    ns = async_ns
    tr = await async_client.start_transaction()
    await tr.set([(Key([ns, "k"]), Value(b"async-val"))])
    await tr.commit()

    tr = await async_client.start_transaction()
    results = await tr.get([Key([ns, "k"])], snapshot=True)
    await tr.commit()

    assert results[0][1] == Value(b"async-val")


@pytest.mark.asyncio
async def test_async_snapshot_get_range(async_client: AsyncFdbGatewayClient, async_ns: str) -> None:
    ns = async_ns
    tr = await async_client.start_transaction()
    await tr.set(
        [
            (Key([ns, "a"]), Value(b"1")),
            (Key([ns, "b"]), Value(b"2")),
        ]
    )
    await tr.commit()

    tr = await async_client.start_transaction()
    results = []
    async for item in tr.get_range(Key([ns, "a"]), Key([ns, "b\x00"]), snapshot=True):
        results.append(item)
    await tr.commit()

    assert len(results) == 2
    assert results[0] == (Key([ns, "a"]), Value(b"1"))
    assert results[1] == (Key([ns, "b"]), Value(b"2"))
