"""Tests for versionstamp retrieval via commit()."""

import pytest
from fdb_gateway import FdbGatewayClient, Key, Value
from fdb_gateway.async_client import AsyncFdbGatewayClient
from fdb_gateway.proto import fdb_gateway_pb2 as pb2


def _stamped_key(ns: str) -> bytes:
    """Build raw key bytes for a SET_VERSIONSTAMPED_KEY mutation.

    Layout: tuple-packed prefix + 10-byte placeholder + 4-byte LE offset.
    The offset points to the first byte of the 10-byte placeholder.
    """
    prefix_bytes = Key([ns, "vs-key"]).pack()
    placeholder = b"\x00" * 10
    offset_bytes = len(prefix_bytes).to_bytes(4, "little")
    return prefix_bytes + placeholder + offset_bytes


def test_versionstamp_present_with_stamped_key(client: FdbGatewayClient) -> None:
    """commit() returns a 10-byte versionstamp when a versionstamped mutation is used."""
    # Use a unique sub-namespace and clean up with clear_range so the conftest
    # teardown doesn't try to tuple-decode the raw versionstamped key bytes.
    import uuid as _uuid

    unique_ns = _uuid.uuid4().hex
    tr = client.start_transaction()
    # Call the mutation RPC directly with raw key bytes — the helper
    # set_versionstamped_key() routes through fdb_tuple.pack() which would
    # corrupt the placeholder offset.
    tr._stub.Mutate(
        pb2.MutateRequest(
            transaction_id=tr._id,
            mutation_type=8,  # SET_VERSIONSTAMPED_KEY
            key=pb2.Key(packed=_stamped_key(unique_ns)),
            param=b"stamped-value",
        )
    )
    metrics = tr.commit()

    assert len(metrics.versionstamp) == 10, "versionstamp must be 10 bytes"

    # Clean up: clear the prefix range (raw bytes, not tuple-decoded).
    from fdb_gateway.types import _strinc

    prefix_bytes = Key([unique_ns]).pack()
    with client.start_transaction() as cleanup:
        cleanup._stub.ClearRange(
            pb2.ClearRangeRequest(
                transaction_id=cleanup._id,
                low=pb2.Key(packed=prefix_bytes),
                high=pb2.Key(packed=_strinc(prefix_bytes)),
            )
        )


def test_versionstamp_present_for_plain_write(client: FdbGatewayClient, ns: str) -> None:
    """All committed write transactions receive a 10-byte versionstamp from FDB."""
    tr = client.start_transaction()
    tr.set([(Key([ns, "k"]), Value(b"v"))])
    metrics = tr.commit()

    assert len(metrics.versionstamp) == 10, "versionstamp must be 10 bytes"


@pytest.mark.asyncio
async def test_async_versionstamp_present(async_gateway_address: str, ns: str) -> None:
    """Async commit() returns a versionstamp when a versionstamped mutation is used."""
    async with AsyncFdbGatewayClient(async_gateway_address) as ac:
        tr = await ac.start_transaction()
        await tr._stub.Mutate(
            pb2.MutateRequest(
                transaction_id=tr._id,
                mutation_type=8,  # SET_VERSIONSTAMPED_KEY
                key=pb2.Key(packed=_stamped_key(f"{ns}-async")),
                param=b"async-stamped",
            )
        )
        metrics = await tr.commit()

        assert len(metrics.versionstamp) == 10, "versionstamp must be 10 bytes"
