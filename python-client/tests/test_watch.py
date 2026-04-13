"""Tests for FDB key watch support."""

import asyncio
import threading
import uuid

import pytest
from fdb_gateway import AsyncFdbGatewayClient, FdbGatewayClient, Key, Value


def test_watch_fires_on_key_change(client: FdbGatewayClient) -> None:
    """Watch resolves when a key is modified by another transaction."""
    k = Key([f"watch-test-{uuid.uuid4().hex}"])
    v_initial = Value(b"initial")
    v_changed = Value(b"changed")

    # Write an initial value.
    with client.start_transaction() as tr:
        tr.set([(k, v_initial)])

    # Start watch in a background thread.
    result: list[Exception | None] = [None]
    fired = threading.Event()

    def do_watch() -> None:
        try:
            client.watch(k)
            fired.set()
        except Exception as exc:
            result[0] = exc
            fired.set()

    t = threading.Thread(target=do_watch, daemon=True)
    t.start()

    # Give the watch a moment to register before modifying.
    import time

    time.sleep(0.1)

    # Modify the key — watch should fire.
    with client.start_transaction() as tr:
        tr.set([(k, v_changed)])

    assert fired.wait(timeout=10), "watch did not fire within 10s"
    t.join(timeout=1)
    assert result[0] is None, f"watch raised: {result[0]}"


def test_watch_fires_on_new_key(client: FdbGatewayClient) -> None:
    """Watch resolves when a key that didn't exist is created."""
    k = Key([f"watch-new-{uuid.uuid4().hex}"])

    fired = threading.Event()
    result: list[Exception | None] = [None]

    def do_watch() -> None:
        try:
            client.watch(k)
            fired.set()
        except Exception as exc:
            result[0] = exc
            fired.set()

    t = threading.Thread(target=do_watch, daemon=True)
    t.start()

    import time

    time.sleep(0.1)

    with client.start_transaction() as tr:
        tr.set([(k, Value(b"created"))])

    assert fired.wait(timeout=10), "watch did not fire within 10s"
    t.join(timeout=1)
    assert result[0] is None, f"watch raised: {result[0]}"


@pytest.mark.asyncio
async def test_async_watch_fires(async_gateway_address: str) -> None:
    """Async watch resolves when a key is modified."""
    async with AsyncFdbGatewayClient(async_gateway_address) as ac:
        k = Key([f"async-watch-{uuid.uuid4().hex}"])
        v_initial = Value(b"initial")
        v_changed = Value(b"changed")

        async with await ac.start_transaction() as tr:
            await tr.set([(k, v_initial)])

        async def modify_after_delay() -> None:
            await asyncio.sleep(0.1)
            async with await ac.start_transaction() as tr:
                await tr.set([(k, v_changed)])

        # Run watch and key-modification concurrently.
        await asyncio.wait_for(
            asyncio.gather(ac.watch(k), modify_after_delay()),
            timeout=10,
        )
