"""Tests for transaction semantics: context manager, rollback, @transactional."""

import pytest
from fdb_gateway import FdbGatewayClient, Key, Value
from fdb_gateway.transaction import Transaction


def test_context_manager_commits_on_success(client: FdbGatewayClient, ns: str) -> None:
    with client.start_transaction() as tr:
        tr.set([(Key([ns, "k"]), Value(b"v"))])
    # __exit__ committed; verify it persisted
    with client.start_transaction() as tr:
        assert tr.get([Key([ns, "k"])])[0][1].value == b"v"


def test_context_manager_rolls_back_on_exception(client: FdbGatewayClient, ns: str) -> None:
    try:
        with client.start_transaction() as tr:
            tr.set([(Key([ns, "k"]), Value(b"v"))])
            raise ValueError("intentional error")
    except ValueError:
        pass

    with client.start_transaction() as tr:
        assert tr.get([Key([ns, "k"])])[0][1] is None


def test_explicit_rollback(client: FdbGatewayClient, ns: str) -> None:
    tr = client.start_transaction()
    tr.set([(Key([ns, "k"]), Value(b"v"))])
    tr.rollback()

    with client.start_transaction() as tr2:
        assert tr2.get([Key([ns, "k"])])[0][1] is None


def test_double_commit_raises(client: FdbGatewayClient, ns: str) -> None:
    tr = client.start_transaction()
    tr.commit()
    with pytest.raises(RuntimeError, match="already committed"):
        tr.commit()


def test_double_rollback_is_noop(client: FdbGatewayClient, ns: str) -> None:
    """Rolling back twice should not raise."""
    tr = client.start_transaction()
    tr.rollback()
    tr.rollback()  # second call is silently ignored


def test_use_after_commit_raises(client: FdbGatewayClient, ns: str) -> None:
    with pytest.raises(RuntimeError):
        tr = client.start_transaction()
        tr.commit()
        tr.get([Key([ns, "k"])])  # should raise


def test_transactional_decorator_creates_transaction(client: FdbGatewayClient, ns: str) -> None:
    @client.transactional
    def write_and_read(tr: Transaction, key: Key, value: Value):
        tr.set([(key, value)])
        return tr.get([key])[0][1]

    result = write_and_read(Key([ns, "k"]), Value(b"hello"))
    assert result.value == b"hello"


def test_transactional_decorator_pass_through(client: FdbGatewayClient, ns: str) -> None:
    """@transactional function called with existing Transaction uses it directly."""

    @client.transactional
    def write(tr: Transaction, key: Key, value: Value) -> None:
        tr.set([(key, value)])

    # Call inside an existing transaction
    with client.start_transaction() as tr:
        write(tr, Key([ns, "k"]), Value(b"v"))
        # Not committed yet — visible within the same transaction
        assert tr.get([Key([ns, "k"])])[0][1].value == b"v"
    # Now committed by the outer context manager
    with client.start_transaction() as tr2:
        assert tr2.get([Key([ns, "k"])])[0][1].value == b"v"


def test_transactional_decorator_composable(client: FdbGatewayClient, ns: str) -> None:
    """Two @transactional functions can call each other without extra transactions."""

    @client.transactional
    def inner(tr: Transaction, key: Key, value: Value) -> None:
        tr.set([(key, value)])

    @client.transactional
    def outer(tr: Transaction, ns: str) -> None:
        inner(tr, Key([ns, "a"]), Value(b"1"))
        inner(tr, Key([ns, "b"]), Value(b"2"))

    outer(ns)  # creates one transaction; inner calls pass it through

    with client.start_transaction() as tr:
        assert tr.get([Key([ns, "a"])])[0][1].value == b"1"
        assert tr.get([Key([ns, "b"])])[0][1].value == b"2"


def test_read_write_in_same_transaction(client: FdbGatewayClient, ns: str) -> None:
    """Read, modify, and write back within a single transaction."""
    with client.start_transaction() as tr:
        tr.set([(Key([ns, "counter"]), Value(b"\x00"))])

    with client.start_transaction() as tr:
        results = tr.get([Key([ns, "counter"])])
        current = results[0][1].value[0]
        tr.set([(Key([ns, "counter"]), Value(bytes([current + 1])))])

    with client.start_transaction() as tr:
        assert tr.get([Key([ns, "counter"])])[0][1].value == b"\x01"
