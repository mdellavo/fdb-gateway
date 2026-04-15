"""Compression smoke tests.

Round-trip a 64 KB value to verify that gzip compression is correctly
negotiated between the client and server.  The value is highly compressible
(single repeated byte) so it exercises both encode and decode paths.
"""

import pytest
from fdb_gateway import AsyncFdbGatewayClient, FdbGatewayClient, Key, Value


def test_large_value_compression_roundtrip(client: FdbGatewayClient, ns: str) -> None:
    """Sync: round-trip a 64 KB value over a gzip-compressed channel."""
    large_val = Value(b"\x42" * 64 * 1024)

    with client.start_transaction() as tr:
        tr.set([(Key([ns, "large"]), large_val)])

    with client.start_transaction() as tr:
        results = tr.get([Key([ns, "large"])])

    assert results[0][1] is not None
    assert results[0][1].value == large_val.value


@pytest.fixture
async def async_client(async_gateway_address: str):
    async with AsyncFdbGatewayClient(async_gateway_address) as c:
        yield c


@pytest.mark.asyncio
async def test_async_large_value_compression_roundtrip(
    async_client: AsyncFdbGatewayClient, ns: str
) -> None:
    """Async: round-trip a 64 KB value over a gzip-compressed channel."""
    large_val = Value(b"\x42" * 64 * 1024)

    async with await async_client.start_transaction() as tr:
        await tr.set([(Key([ns, "large-async"]), large_val)])

    async with await async_client.start_transaction() as tr:
        results = await tr.get([Key([ns, "large-async"])])

    assert results[0][1] is not None
    assert results[0][1].value == large_val.value
