"""Integration tests for GetMappedRange."""

import uuid

import fdb.tuple as fdb_tuple
import pytest
from fdb_gateway import AsyncFdbGatewayClient, FdbGatewayClient, Key, MappedKeyValue, Value

# Layout:
#   data  keys: ("data",  ns, i)  → b"val<i>"
#   index keys: ("index", ns, i)  → b""
#
# Mapper: pack(("data", ns, "{K[2]}", "{...}"))
#   For each index key ("index", ns, i), fetch all keys under ("data", ns, i, ...)


def _ns() -> str:
    return str(uuid.uuid4())


def _make_data(ns: str) -> tuple[list, list]:
    data = [(Key(["data", ns, i]), Value(f"val{i}".encode())) for i in range(5)]
    index = [(Key(["index", ns, i]), Value(b"")) for i in range(5)]
    return data, index


def _make_mapper(ns: str) -> bytes:
    return fdb_tuple.pack(("data", ns, "{K[2]}", "{...}"))


def _check_results(results: list[MappedKeyValue]) -> None:
    assert len(results) == 5, f"expected 5 entries, got {len(results)}"
    seen = []
    for mkv in results:
        # primary key = ("index", ns, i)
        _, _, i = mkv.key
        assert len(mkv.mapped) == 1, "expected one secondary row per primary"
        dk, dv = mkv.mapped[0]
        _, _, di = dk
        assert di == i, f"secondary key index mismatch: {di} != {i}"
        assert dv.value == f"val{i}".encode()
        seen.append(i)
    assert sorted(seen) == list(range(5))


# ── sync ──────────────────────────────────────────────────────────────────────


def test_get_mapped_range(gateway_address):
    client = FdbGatewayClient(gateway_address)
    ns = _ns()
    data, index = _make_data(ns)
    mapper = _make_mapper(ns)

    with client.start_transaction() as tr:
        tr.set(data)
        tr.set(index)

    low = Key(["index", ns])
    high = Key(["index", ns + "\x00"])

    with client.start_transaction() as tr:
        results = list(tr.get_mapped_range(low, high, mapper))

    _check_results(results)


# ── async ─────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_async_get_mapped_range(gateway_address):
    client = AsyncFdbGatewayClient(gateway_address)
    ns = _ns()
    data, index = _make_data(ns)
    mapper = _make_mapper(ns)

    async with await client.start_transaction() as tr:
        await tr.set(data)
        await tr.set(index)

    low = Key(["index", ns])
    high = Key(["index", ns + "\x00"])

    async with await client.start_transaction() as tr:
        results = [mkv async for mkv in tr.get_mapped_range(low, high, mapper)]

    _check_results(results)
