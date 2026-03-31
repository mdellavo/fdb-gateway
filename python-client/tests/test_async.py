"""Tests for the async client (AsyncFdbGatewayClient / AsyncTransaction)."""

import pytest
from fdb_gateway import AsyncFdbGatewayClient, Key, Value
from fdb_gateway.async_transaction import AsyncTransaction


@pytest.fixture
async def async_client(async_gateway_address: str):
    async with AsyncFdbGatewayClient(async_gateway_address) as c:
        yield c


@pytest.fixture
async def async_ns(async_client: AsyncFdbGatewayClient) -> str:
    """Unique namespace for each async test, with cleanup."""
    import uuid

    prefix = uuid.uuid4().hex
    yield prefix
    # Cleanup
    async with await async_client.start_transaction() as tr:
        rows = [r async for r in tr.get_range(Key([prefix]), Key([prefix + "\x00"]))]
        if rows:
            await tr.delete([k for k, _ in rows])


@pytest.mark.asyncio
async def test_async_set_get(async_client: AsyncFdbGatewayClient, async_ns: str) -> None:
    async with await async_client.start_transaction() as tr:
        await tr.set([(Key([async_ns, "k"]), Value(b"hello"))])

    async with await async_client.start_transaction() as tr:
        results = await tr.get([Key([async_ns, "k"])])

    assert results[0][1] is not None
    assert results[0][1].value == b"hello"


@pytest.mark.asyncio
async def test_async_get_missing_key(async_client: AsyncFdbGatewayClient, async_ns: str) -> None:
    async with await async_client.start_transaction() as tr:
        results = await tr.get([Key([async_ns, "missing"])])
    assert results[0][1] is None


@pytest.mark.asyncio
async def test_async_delete(async_client: AsyncFdbGatewayClient, async_ns: str) -> None:
    async with await async_client.start_transaction() as tr:
        await tr.set([(Key([async_ns, "k"]), Value(b"v"))])

    async with await async_client.start_transaction() as tr:
        await tr.delete([Key([async_ns, "k"])])

    async with await async_client.start_transaction() as tr:
        results = await tr.get([Key([async_ns, "k"])])
    assert results[0][1] is None


@pytest.mark.asyncio
async def test_async_rollback(async_client: AsyncFdbGatewayClient, async_ns: str) -> None:
    tr = await async_client.start_transaction()
    await tr.set([(Key([async_ns, "k"]), Value(b"v"))])
    await tr.rollback()

    async with await async_client.start_transaction() as tr2:
        results = await tr2.get([Key([async_ns, "k"])])
    assert results[0][1] is None


@pytest.mark.asyncio
async def test_async_context_manager_rollback_on_exception(
    async_client: AsyncFdbGatewayClient, async_ns: str
) -> None:
    try:
        async with await async_client.start_transaction() as tr:
            await tr.set([(Key([async_ns, "k"]), Value(b"v"))])
            raise ValueError("oops")
    except ValueError:
        pass

    async with await async_client.start_transaction() as tr2:
        results = await tr2.get([Key([async_ns, "k"])])
    assert results[0][1] is None


@pytest.mark.asyncio
async def test_async_get_range(async_client: AsyncFdbGatewayClient, async_ns: str) -> None:
    async with await async_client.start_transaction() as tr:
        await tr.set([(Key([async_ns, i]), Value(str(i).encode())) for i in range(10)])

    async with await async_client.start_transaction() as tr:
        rows = [r async for r in tr.get_range(Key([async_ns]), Key([async_ns, 10]))]

    assert len(rows) == 10
    indices = [k[1] for k, _ in rows]
    assert indices == list(range(10))


@pytest.mark.asyncio
async def test_async_get_range_pagination(
    async_client: AsyncFdbGatewayClient, async_ns: str
) -> None:
    """25 keys with page_size=5 should yield 25 results transparently."""
    async with await async_client.start_transaction() as tr:
        await tr.set([(Key([async_ns, i]), Value(str(i).encode())) for i in range(25)])

    async with await async_client.start_transaction() as tr:
        rows = [r async for r in tr.get_range(Key([async_ns]), Key([async_ns, 25]), page_size=5)]

    assert len(rows) == 25


@pytest.mark.asyncio
async def test_async_transactional_decorator(
    async_client: AsyncFdbGatewayClient, async_ns: str
) -> None:
    @async_client.transactional
    async def write_and_read(tr: AsyncTransaction, key: Key, value: Value):
        await tr.set([(key, value)])
        results = await tr.get([key])
        return results[0][1]

    result = await write_and_read(Key([async_ns, "k"]), Value(b"async-hello"))
    assert result.value == b"async-hello"


@pytest.mark.asyncio
async def test_async_transactional_pass_through(
    async_client: AsyncFdbGatewayClient, async_ns: str
) -> None:
    @async_client.transactional
    async def write(tr: AsyncTransaction, key: Key, value: Value) -> None:
        await tr.set([(key, value)])

    async with await async_client.start_transaction() as tr:
        await write(tr, Key([async_ns, "k"]), Value(b"v"))
        # should be visible in the same transaction before commit
        results = await tr.get([Key([async_ns, "k"])])
        assert results[0][1].value == b"v"
