"""
pytest configuration and fixtures for fdb-gateway e2e tests.

The full stack (FDB + gateway) is brought up via docker-compose using
testcontainers.  Docker images must be pre-built before running:

    docker-compose build

Then run:

    cd python-client
    pip install -e ".[test]"
    pytest tests/ -v
"""

import socket
import time
import uuid
from pathlib import Path

import pytest
from fdb_gateway import FdbGatewayClient, Key
from testcontainers.compose import DockerCompose

PROJECT_ROOT = Path(__file__).parent.parent.parent  # repo root
GATEWAY_PORT = 50051


def _wait_for_port(host: str, port: int, timeout: float = 90.0) -> None:
    """Block until the TCP port is accepting connections."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError:
            time.sleep(0.5)
    raise TimeoutError(
        f"Port {host}:{port} not ready after {timeout}s — ensure docker-compose build has been run"
    )


@pytest.fixture(scope="session")
def compose():
    """
    Start the full stack via docker-compose and yield the DockerCompose object.

    Requires ``docker-compose build`` to have been run at least once so that
    the gateway image exists.
    """
    with DockerCompose(str(PROJECT_ROOT)) as dc:
        yield dc


@pytest.fixture(scope="session")
def gateway_address(compose: DockerCompose):
    """Yield the gateway gRPC address once the stack is ready."""
    host = compose.get_service_host("gateway", GATEWAY_PORT)
    port = int(compose.get_service_port("gateway", GATEWAY_PORT))
    _wait_for_port(host, port)
    return f"{host}:{port}"


def create_fdb_tenant(compose: DockerCompose, name: str) -> None:
    """Create an FDB tenant via fdbcli. Tenant mode is enabled at cluster init."""
    _, stderr, rc = compose.exec_in_container(
        ["fdbcli", "--exec", f"tenant create {name}"],
        service_name="fdb",
    )
    if rc != 0:
        raise RuntimeError(f"fdbcli tenant create {name} failed (rc={rc}): {stderr}")


@pytest.fixture(scope="session")
def client(gateway_address: str) -> FdbGatewayClient:
    with FdbGatewayClient(gateway_address) as c:
        yield c


@pytest.fixture(scope="session")
def async_gateway_address(gateway_address: str) -> str:
    """Yield the gateway address for async client construction."""
    return gateway_address


@pytest.fixture
def ns(client: FdbGatewayClient) -> str:
    """
    Unique namespace prefix per test.

    All keys written during a test use this prefix so they are isolated from
    other tests.  The fixture cleans up on teardown.
    """
    prefix = uuid.uuid4().hex
    yield prefix
    # Cleanup: delete every key in the namespace
    with client.start_transaction() as tr:
        rows = list(tr.get_range(Key([prefix]), Key([prefix + "\x00"])))
        if rows:
            tr.delete([k for k, _ in rows])
