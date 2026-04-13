"""Tests for FDB tenant support."""

import uuid

import pytest
from conftest import create_fdb_tenant
from fdb_gateway import AsyncFdbGatewayClient, FdbGatewayClient, Key, Value
from testcontainers.compose import DockerCompose


@pytest.fixture(scope="module")
def tenant_a(compose: DockerCompose) -> str:
    name = f"tenant_a_{uuid.uuid4().hex[:8]}"
    create_fdb_tenant(compose, name)
    return name


@pytest.fixture(scope="module")
def tenant_b(compose: DockerCompose) -> str:
    name = f"tenant_b_{uuid.uuid4().hex[:8]}"
    create_fdb_tenant(compose, name)
    return name


def test_tenant_set_get(client: FdbGatewayClient, tenant_a: str) -> None:
    """Write a key in a tenant and read it back; verify root keyspace isolation."""
    k = Key([f"tenant-test-{uuid.uuid4().hex}"])
    v = Value(b"tenant-value")

    with client.start_transaction(tenant=tenant_a) as tr:
        tr.set([(k, v)])

    with client.start_transaction(tenant=tenant_a) as tr:
        results = tr.get([k])
    assert results[0][1] is not None
    assert results[0][1].value == b"tenant-value"

    # Same key should not be visible in the root keyspace
    with client.start_transaction() as tr:
        root_results = tr.get([k])
    assert root_results[0][1] is None


def test_tenant_isolation(client: FdbGatewayClient, tenant_a: str, tenant_b: str) -> None:
    """Keys written in tenant A must not be visible from tenant B."""
    k = Key([f"isolation-test-{uuid.uuid4().hex}"])
    v = Value(b"only-in-a")

    with client.start_transaction(tenant=tenant_a) as tr:
        tr.set([(k, v)])

    with client.start_transaction(tenant=tenant_b) as tr:
        results = tr.get([k])
    assert results[0][1] is None


@pytest.mark.asyncio
async def test_async_tenant_set_get(async_gateway_address: str, tenant_a: str) -> None:
    """Async variant: write/read in a tenant."""
    async with AsyncFdbGatewayClient(async_gateway_address) as ac:
        k = Key([f"async-tenant-test-{uuid.uuid4().hex}"])
        v = Value(b"async-tenant-value")

        async with await ac.start_transaction(tenant=tenant_a) as tr:
            await tr.set([(k, v)])

        async with await ac.start_transaction(tenant=tenant_a) as tr:
            results = await tr.get([k])

    assert results[0][1] is not None
    assert results[0][1].value == b"async-tenant-value"
