"""Integration tests for atomic mutation operations."""

import struct

import pytest
from fdb_gateway import AsyncFdbGatewayClient, FdbGatewayClient, Key, Value
from fdb_gateway.pipeline import PipelineCommitResult

# ── sync ──────────────────────────────────────────────────────────────────────


def test_add_counter(gateway_address):
    client = FdbGatewayClient(gateway_address)
    key = Key(["test_add"])

    with client.start_transaction() as tr:
        tr.set([(key, Value(struct.pack("<q", 0)))])

    for _ in range(3):
        with client.start_transaction() as tr:
            tr.add(key, 1)

    with client.start_transaction() as tr:
        vals = tr.get([key])

    (n,) = struct.unpack("<q", vals[0][1].value)
    assert n == 3


def test_add_decrement(gateway_address):
    client = FdbGatewayClient(gateway_address)
    key = Key(["test_add_dec"])

    with client.start_transaction() as tr:
        tr.set([(key, Value(struct.pack("<q", 10)))])

    with client.start_transaction() as tr:
        tr.add(key, -3)

    with client.start_transaction() as tr:
        vals = tr.get([key])

    (n,) = struct.unpack("<q", vals[0][1].value)
    assert n == 7


def test_bit_and_mask(gateway_address):
    client = FdbGatewayClient(gateway_address)
    key = Key(["test_bit_and"])

    with client.start_transaction() as tr:
        tr.set([(key, Value(b"\xff"))])

    with client.start_transaction() as tr:
        tr.bit_and(key, b"\x0f")

    with client.start_transaction() as tr:
        vals = tr.get([key])

    assert vals[0][1].value == b"\x0f"


def test_compare_and_clear_match(gateway_address):
    client = FdbGatewayClient(gateway_address)
    key = Key(["test_cac_match"])

    with client.start_transaction() as tr:
        tr.set([(key, Value(b"expected"))])

    with client.start_transaction() as tr:
        tr.compare_and_clear(key, b"expected")

    with client.start_transaction() as tr:
        vals = tr.get([key])

    assert vals[0][1] is None, "key should have been cleared"


def test_compare_and_clear_no_match(gateway_address):
    client = FdbGatewayClient(gateway_address)
    key = Key(["test_cac_nomatch"])

    with client.start_transaction() as tr:
        tr.set([(key, Value(b"actual"))])

    with client.start_transaction() as tr:
        tr.compare_and_clear(key, b"wrong")

    with client.start_transaction() as tr:
        vals = tr.get([key])

    assert vals[0][1].value == b"actual", "key should be unchanged"


def test_pipeline_add(gateway_address):
    client = FdbGatewayClient(gateway_address)
    key = Key(["test_pipe_add"])

    with client.start_transaction() as tr:
        tr.set([(key, Value(struct.pack("<q", 0)))])

    pipeline = client.pipeline()
    results = pipeline.add(key, 5).execute()
    # results[-1] is implicit commit, results[0] is add (None)
    assert results[0] is None  # mutate = no payload

    with client.start_transaction() as tr:
        vals = tr.get([key])

    (n,) = struct.unpack("<q", vals[0][1].value)
    assert n == 5


# ── async ─────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_async_add_counter(gateway_address):
    client = AsyncFdbGatewayClient(gateway_address)
    key = Key(["test_async_add"])

    async with await client.start_transaction() as tr:
        await tr.set([(key, Value(struct.pack("<q", 0)))])

    for _ in range(3):
        async with await client.start_transaction() as tr:
            await tr.add(key, 1)

    async with await client.start_transaction() as tr:
        vals = await tr.get([key])

    (n,) = struct.unpack("<q", vals[0][1].value)
    assert n == 3


@pytest.mark.asyncio
async def test_async_compare_and_clear_match(gateway_address):
    client = AsyncFdbGatewayClient(gateway_address)
    key = Key(["test_async_cac"])

    async with await client.start_transaction() as tr:
        await tr.set([(key, Value(b"expected"))])

    async with await client.start_transaction() as tr:
        await tr.compare_and_clear(key, b"expected")

    async with await client.start_transaction() as tr:
        vals = await tr.get([key])

    assert vals[0][1] is None


@pytest.mark.asyncio
async def test_async_pipeline_add(gateway_address):
    client = AsyncFdbGatewayClient(gateway_address)
    key = Key(["test_async_pipe_add"])

    async with await client.start_transaction() as tr:
        await tr.set([(key, Value(struct.pack("<q", 0)))])

    pipeline = client.pipeline()
    results = await pipeline.add(key, 7).execute()
    assert results[0] is None  # mutate = no payload

    async with await client.start_transaction() as tr:
        vals = await tr.get([key])

    (n,) = struct.unpack("<q", vals[0][1].value)
    assert n == 7


def test_pipeline_commit_has_versionstamp(gateway_address, ns):
    """Pipeline implicit commit returns a 10-byte versionstamp."""
    client = FdbGatewayClient(gateway_address)
    results = client.pipeline().set([(Key([ns, "k"]), Value(b"v"))]).execute()
    commit = results[-1]
    assert isinstance(commit, PipelineCommitResult)
    assert commit.versionstamp is not None
    assert len(commit.versionstamp) == 10


def test_pipeline_explicit_commit_has_versionstamp(gateway_address, ns):
    """Pipeline explicit commit also returns a 10-byte versionstamp."""
    client = FdbGatewayClient(gateway_address)
    results = client.pipeline().set([(Key([ns, "k2"]), Value(b"v"))]).commit().execute()
    commit = results[-1]
    assert isinstance(commit, PipelineCommitResult)
    assert commit.versionstamp is not None
    assert len(commit.versionstamp) == 10


@pytest.mark.asyncio
async def test_async_pipeline_commit_has_versionstamp(gateway_address, ns):
    """Async pipeline implicit commit returns a 10-byte versionstamp."""
    client = AsyncFdbGatewayClient(gateway_address)
    results = await client.pipeline().set([(Key([ns, "k3"]), Value(b"v"))]).execute()
    commit = results[-1]
    assert isinstance(commit, PipelineCommitResult)
    assert commit.versionstamp is not None
    assert len(commit.versionstamp) == 10
