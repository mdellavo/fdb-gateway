"""Tests for per-transaction metrics returned by commit()."""

import uuid

import pytest
from fdb_gateway import FdbGatewayClient, Key, Value
from fdb_gateway.async_client import AsyncFdbGatewayClient
from fdb_gateway.types import TransactionMetrics


@pytest.fixture
async def async_client(async_gateway_address: str):
    async with AsyncFdbGatewayClient(async_gateway_address) as c:
        yield c


@pytest.fixture
async def async_ns() -> str:
    return uuid.uuid4().hex


# ── Sync metrics tests ────────────────────────────────────────────────────────


def test_basic_metrics(client: FdbGatewayClient, ns: str) -> None:
    """keys_written, keys_read, commit_latency_ms are populated."""
    tr = client.start_transaction()
    tr.set([(Key([ns, "k1"]), Value(b"v1")), (Key([ns, "k2"]), Value(b"v2"))])
    tr.get([Key([ns, "k1"])])
    metrics: TransactionMetrics = tr.commit()

    assert metrics.keys_written == 2
    assert metrics.keys_read == 1
    assert metrics.keys_deleted == 0
    assert metrics.range_results == 0
    assert metrics.commit_latency_ms > 0
    assert metrics.conflict_retries == 0


def test_delete_metrics(client: FdbGatewayClient, ns: str) -> None:
    tr = client.start_transaction()
    tr.set([(Key([ns, "k"]), Value(b"v"))])
    tr.delete([Key([ns, "k"])])
    metrics = tr.commit()

    assert metrics.keys_written == 1
    assert metrics.keys_deleted == 1


def test_range_metrics(client: FdbGatewayClient, ns: str) -> None:
    """range_results counts items yielded by get_range."""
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
    results = list(tr.get_range(Key([ns, "a"]), Key([ns, "c\x00"])))
    metrics = tr.commit()

    assert len(results) == 3
    assert metrics.range_results == 3


def test_conflict_retries_zero(client: FdbGatewayClient, ns: str) -> None:
    """conflict_retries is 0 for a clean transactional call."""
    result_metrics: list[TransactionMetrics] = []

    @client.transactional
    def write(tr, key: Key) -> None:
        tr.set([(key, Value(b"x"))])

    write(Key([ns, "ctr"]))
    # transactional() calls commit() internally; we can't get metrics from it
    # directly. Instead verify the non-decorated path:
    tr = client.start_transaction()
    tr.set([(Key([ns, "direct"]), Value(b"y"))])
    m = tr.commit()
    result_metrics.append(m)

    assert result_metrics[0].conflict_retries == 0


def test_multiple_get_calls_accumulate(client: FdbGatewayClient, ns: str) -> None:
    """Multiple get() calls within one transaction sum their key counts."""
    tr = client.start_transaction()
    tr.set(
        [
            (Key([ns, "a"]), Value(b"1")),
            (Key([ns, "b"]), Value(b"2")),
        ]
    )
    tr.commit()

    tr = client.start_transaction()
    tr.get([Key([ns, "a"])])
    tr.get([Key([ns, "b"])])
    metrics = tr.commit()

    assert metrics.keys_read == 2


# ── Async metrics tests ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_async_basic_metrics(async_client: AsyncFdbGatewayClient, async_ns: str) -> None:
    ns = async_ns
    tr = await async_client.start_transaction()
    await tr.set([(Key([ns, "k1"]), Value(b"v1")), (Key([ns, "k2"]), Value(b"v2"))])
    await tr.get([Key([ns, "k1"])])
    metrics: TransactionMetrics = await tr.commit()

    assert metrics.keys_written == 2
    assert metrics.keys_read == 1
    assert metrics.commit_latency_ms > 0
    assert metrics.conflict_retries == 0


@pytest.mark.asyncio
async def test_async_range_metrics(async_client: AsyncFdbGatewayClient, async_ns: str) -> None:
    ns = async_ns
    tr = await async_client.start_transaction()
    await tr.set(
        [
            (Key([ns, "a"]), Value(b"1")),
            (Key([ns, "b"]), Value(b"2")),
            (Key([ns, "c"]), Value(b"3")),
        ]
    )
    await tr.commit()

    tr = await async_client.start_transaction()
    results = []
    async for item in tr.get_range(Key([ns, "a"]), Key([ns, "c\x00"])):
        results.append(item)
    metrics = await tr.commit()

    assert len(results) == 3
    assert metrics.range_results == 3
