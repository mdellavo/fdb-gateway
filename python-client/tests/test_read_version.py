"""Integration tests for GetReadVersion / SetReadVersion."""

import pytest
from fdb_gateway import AsyncFdbGatewayClient, FdbGatewayClient, Key, Value

# ── sync ──────────────────────────────────────────────────────────────────────


def test_get_read_version_returns_positive(gateway_address):
    client = FdbGatewayClient(gateway_address)
    with client.start_transaction() as tr:
        version = tr.get_read_version()
    assert version > 0, f"read version should be positive, got {version}"


def test_set_read_version_pins_snapshot(gateway_address, ns):
    client = FdbGatewayClient(gateway_address)
    key = Key([ns, "rv-key"])

    # Write "v1".
    with client.start_transaction() as tr:
        tr.set([(key, Value(b"v1"))])

    # Capture a read version after v1 is committed.
    with client.start_transaction() as tr:
        pinned = tr.get_read_version()

    # Overwrite with "v2".
    with client.start_transaction() as tr:
        tr.set([(key, Value(b"v2"))])

    # A transaction pinned to the old version should still see "v1".
    with client.start_transaction() as tr:
        tr.set_read_version(pinned)
        results = tr.get([key])

    assert results[0][1] is not None
    assert results[0][1].value == b"v1", "pinned transaction should see v1, not v2"


# ── async ─────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_async_get_read_version_returns_positive(gateway_address):
    client = AsyncFdbGatewayClient(gateway_address)
    async with await client.start_transaction() as tr:
        version = await tr.get_read_version()
    assert version > 0, f"read version should be positive, got {version}"


@pytest.mark.asyncio
async def test_async_set_read_version_pins_snapshot(gateway_address, ns):
    client = AsyncFdbGatewayClient(gateway_address)
    key = Key([ns, "async-rv-key"])

    # Write "v1".
    async with await client.start_transaction() as tr:
        await tr.set([(key, Value(b"v1"))])

    # Capture a read version after v1 is committed.
    async with await client.start_transaction() as tr:
        pinned = await tr.get_read_version()

    # Overwrite with "v2".
    async with await client.start_transaction() as tr:
        await tr.set([(key, Value(b"v2"))])

    # A transaction pinned to the old version should still see "v1".
    async with await client.start_transaction() as tr:
        await tr.set_read_version(pinned)
        results = await tr.get([key])

    assert results[0][1] is not None
    assert results[0][1].value == b"v1", "pinned async transaction should see v1, not v2"
