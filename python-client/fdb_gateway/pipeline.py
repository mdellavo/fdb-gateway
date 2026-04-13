"""
Pipeline builders for batching multiple FDB commands into a single RPC round-trip.

Usage (sync)::

    results = (
        client.pipeline()
        .set([(Key(["ns", "k1"]), Value(b"v1"))])
        .get([Key(["ns", "k1"])])
        .execute()
    )

Usage (async)::

    results = await (
        client.pipeline()
        .set([(Key(["ns", "k1"]), Value(b"v1"))])
        .get([Key(["ns", "k1"])])
        .execute()
    )
"""

from __future__ import annotations

from dataclasses import dataclass

from .proto import fdb_gateway_pb2 as pb2
from .types import Key, Value, _strinc


@dataclass
class PipelineGetResult:
    """Result of a ``get`` pipeline command."""

    results: list[tuple[Key, Value | None]]
    """Values in the same order as the requested keys; ``None`` = key not found."""


@dataclass
class PipelineGetRangeResult:
    """Result of a ``get_range`` pipeline command."""

    results: list[tuple[Key, Value]]
    """All key-value pairs in the requested range."""


@dataclass
class PipelineCommitResult:
    """Result of a ``commit`` command (explicit or implicit)."""

    versionstamp: bytes | None
    """10-byte committed versionstamp; ``None`` for read-only transactions."""


# Type alias for a single pipeline command result.
# None is returned for set / delete / mutate / clear_range commands (no meaningful payload).
PipelineResult = PipelineGetResult | PipelineGetRangeResult | PipelineCommitResult | None


def _decode_results(proto_results: list) -> list[PipelineResult]:
    """Convert a list of ``PipelineCommandResult`` proto messages to Python objects."""
    out: list[PipelineResult] = []
    for r in proto_results:
        which = r.WhichOneof("result")
        if which == "get":
            out.append(
                PipelineGetResult(
                    results=[
                        (
                            Key.unpack(kr.key.packed),
                            Value(kr.value) if kr.HasField("value") else None,
                        )
                        for kr in r.get.results
                    ]
                )
            )
        elif which == "get_range":
            out.append(
                PipelineGetRangeResult(
                    results=[
                        (Key.unpack(kv.key.packed), Value(kv.value)) for kv in r.get_range.results
                    ]
                )
            )
        elif which == "commit":
            vs = r.commit.versionstamp
            out.append(PipelineCommitResult(versionstamp=bytes(vs) if vs else None))
        else:
            # set, delete, clear_range, mutate — no payload
            out.append(None)
    return out


class Pipeline:
    """
    Synchronous pipeline builder.

    Obtain via :meth:`FdbGatewayClient.pipeline`.  Add commands via the
    builder methods, then call :meth:`execute` to send them all in a single
    ``ExecutePipeline`` RPC.
    """

    def __init__(self, stub: pb2.__class__) -> None:  # type: ignore[valid-type]
        self._stub = stub
        self._commands: list[pb2.PipelineCommand] = []

    def get(self, keys: list[Key], *, snapshot: bool = False) -> Pipeline:
        """Fetch multiple keys."""
        self._commands.append(
            pb2.PipelineCommand(
                get=pb2.PipelineGetCommand(
                    keys=[pb2.Key(packed=k.pack()) for k in keys],
                    snapshot=snapshot,
                )
            )
        )
        return self

    def set(self, entries: list[tuple[Key, Value]]) -> Pipeline:
        """Write multiple key-value pairs."""
        self._commands.append(
            pb2.PipelineCommand(
                set=pb2.PipelineSetCommand(
                    entries=[
                        pb2.KeyValue(key=pb2.Key(packed=k.pack()), value=v.value)
                        for k, v in entries
                    ]
                )
            )
        )
        return self

    def delete(self, keys: list[Key]) -> Pipeline:
        """Delete multiple keys."""
        self._commands.append(
            pb2.PipelineCommand(
                delete=pb2.PipelineDeleteCommand(keys=[pb2.Key(packed=k.pack()) for k in keys])
            )
        )
        return self

    def get_range(
        self,
        low: Key,
        high: Key,
        limit: int = 0,
        descending: bool = False,
        *,
        snapshot: bool = False,
    ) -> Pipeline:
        """Collect all key-value pairs in ``[low, high)``."""
        self._commands.append(
            pb2.PipelineCommand(
                get_range=pb2.PipelineGetRangeCommand(
                    low=pb2.Key(packed=low.pack()),
                    high=pb2.Key(packed=high.pack()),
                    limit=limit,
                    descending=descending,
                    snapshot=snapshot,
                )
            )
        )
        return self

    def clear_range(self, low: Key, high: Key) -> Pipeline:
        """Atomically delete all keys in ``[low, high)``."""
        self._commands.append(
            pb2.PipelineCommand(
                clear_range=pb2.PipelineClearRangeCommand(
                    low=pb2.Key(packed=low.pack()),
                    high=pb2.Key(packed=high.pack()),
                )
            )
        )
        return self

    def clear_range_prefix(self, prefix: Key) -> Pipeline:
        """Atomically delete all keys sharing the tuple prefix *prefix*."""
        low_bytes = prefix.pack()
        high_bytes = _strinc(low_bytes)
        self._commands.append(
            pb2.PipelineCommand(
                clear_range=pb2.PipelineClearRangeCommand(
                    low=pb2.Key(packed=low_bytes),
                    high=pb2.Key(packed=high_bytes),
                )
            )
        )
        return self

    # ── Atomic mutations ──────────────────────────────────────────────────────

    def _mutate(self, mutation_type: int, key: Key, param: bytes) -> Pipeline:
        self._commands.append(
            pb2.PipelineCommand(
                mutate=pb2.PipelineMutateCommand(
                    mutation_type=mutation_type,
                    key=pb2.Key(packed=key.pack()),
                    param=param,
                )
            )
        )
        return self

    def add(self, key: Key, delta: int) -> Pipeline:
        """Atomically add *delta* to the 8-byte little-endian integer at *key*."""
        return self._mutate(1, key, delta.to_bytes(8, "little", signed=True))

    def bit_and(self, key: Key, mask: bytes | Value) -> Pipeline:
        """Atomically bitwise-AND the value at *key* with *mask*."""
        return self._mutate(2, key, mask.value if isinstance(mask, Value) else bytes(mask))

    def bit_or(self, key: Key, operand: bytes | Value) -> Pipeline:
        """Atomically bitwise-OR the value at *key* with *operand*."""
        return self._mutate(3, key, operand.value if isinstance(operand, Value) else bytes(operand))

    def bit_xor(self, key: Key, operand: bytes | Value) -> Pipeline:
        """Atomically bitwise-XOR the value at *key* with *operand*."""
        return self._mutate(4, key, operand.value if isinstance(operand, Value) else bytes(operand))

    def append_if_fits(self, key: Key, suffix: bytes | Value) -> Pipeline:
        """Atomically append *suffix* to the value at *key* if it fits."""
        return self._mutate(5, key, suffix.value if isinstance(suffix, Value) else bytes(suffix))

    def atomic_max(self, key: Key, candidate: bytes | Value) -> Pipeline:
        """Atomically set *key* to the lex max of its value and *candidate*."""
        return self._mutate(
            6, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    def atomic_min(self, key: Key, candidate: bytes | Value) -> Pipeline:
        """Atomically set *key* to the lex min of its value and *candidate*."""
        return self._mutate(
            7, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    def set_versionstamped_key(self, key: Key, value: bytes | Value) -> Pipeline:
        """Set *key* (containing a versionstamp placeholder) to *value*."""
        return self._mutate(8, key, value.value if isinstance(value, Value) else bytes(value))

    def set_versionstamped_value(self, key: Key, value: bytes | Value) -> Pipeline:
        """Set *key* to *value* (which contains a versionstamp placeholder)."""
        return self._mutate(9, key, value.value if isinstance(value, Value) else bytes(value))

    def byte_max(self, key: Key, candidate: bytes | Value) -> Pipeline:
        """Atomically set *key* to the byte-wise max of its value and *candidate*."""
        return self._mutate(
            11, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    def byte_min(self, key: Key, candidate: bytes | Value) -> Pipeline:
        """Atomically set *key* to the byte-wise min of its value and *candidate*."""
        return self._mutate(
            10, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    def compare_and_clear(self, key: Key, expected: bytes | Value) -> Pipeline:
        """Clear *key* if its current value equals *expected*; otherwise no-op."""
        return self._mutate(
            12, key, expected.value if isinstance(expected, Value) else bytes(expected)
        )

    def commit(self) -> Pipeline:
        """
        Explicitly commit at this position in the pipeline.

        This is optional — the server commits implicitly after all commands if
        no explicit commit is present.  Use this to commit mid-pipeline.
        """
        self._commands.append(pb2.PipelineCommand(commit=pb2.PipelineCommitCommand()))
        return self

    def execute(self) -> list[PipelineResult]:
        """
        Execute the pipeline.

        Returns a list of :data:`PipelineResult` objects in the same order as
        the commands (including an implicit commit entry at the end if no
        explicit ``commit()`` was added).
        """
        resp = self._stub.ExecutePipeline(pb2.ExecutePipelineRequest(commands=self._commands))
        return _decode_results(resp.results)


class AsyncPipeline:
    """
    Async pipeline builder (uses ``grpc.aio``).

    Obtain via :meth:`AsyncFdbGatewayClient.pipeline`.
    """

    def __init__(self, stub: pb2.__class__) -> None:  # type: ignore[valid-type]
        self._stub = stub
        self._commands: list[pb2.PipelineCommand] = []

    def get(self, keys: list[Key], *, snapshot: bool = False) -> AsyncPipeline:
        """Fetch multiple keys."""
        self._commands.append(
            pb2.PipelineCommand(
                get=pb2.PipelineGetCommand(
                    keys=[pb2.Key(packed=k.pack()) for k in keys],
                    snapshot=snapshot,
                )
            )
        )
        return self

    def set(self, entries: list[tuple[Key, Value]]) -> AsyncPipeline:
        """Write multiple key-value pairs."""
        self._commands.append(
            pb2.PipelineCommand(
                set=pb2.PipelineSetCommand(
                    entries=[
                        pb2.KeyValue(key=pb2.Key(packed=k.pack()), value=v.value)
                        for k, v in entries
                    ]
                )
            )
        )
        return self

    def delete(self, keys: list[Key]) -> AsyncPipeline:
        """Delete multiple keys."""
        self._commands.append(
            pb2.PipelineCommand(
                delete=pb2.PipelineDeleteCommand(keys=[pb2.Key(packed=k.pack()) for k in keys])
            )
        )
        return self

    def get_range(
        self,
        low: Key,
        high: Key,
        limit: int = 0,
        descending: bool = False,
        *,
        snapshot: bool = False,
    ) -> AsyncPipeline:
        """Collect all key-value pairs in ``[low, high)``."""
        self._commands.append(
            pb2.PipelineCommand(
                get_range=pb2.PipelineGetRangeCommand(
                    low=pb2.Key(packed=low.pack()),
                    high=pb2.Key(packed=high.pack()),
                    limit=limit,
                    descending=descending,
                    snapshot=snapshot,
                )
            )
        )
        return self

    def clear_range(self, low: Key, high: Key) -> AsyncPipeline:
        """Atomically delete all keys in ``[low, high)``."""
        self._commands.append(
            pb2.PipelineCommand(
                clear_range=pb2.PipelineClearRangeCommand(
                    low=pb2.Key(packed=low.pack()),
                    high=pb2.Key(packed=high.pack()),
                )
            )
        )
        return self

    def clear_range_prefix(self, prefix: Key) -> AsyncPipeline:
        """Atomically delete all keys sharing the tuple prefix *prefix*."""
        low_bytes = prefix.pack()
        high_bytes = _strinc(low_bytes)
        self._commands.append(
            pb2.PipelineCommand(
                clear_range=pb2.PipelineClearRangeCommand(
                    low=pb2.Key(packed=low_bytes),
                    high=pb2.Key(packed=high_bytes),
                )
            )
        )
        return self

    # ── Atomic mutations ──────────────────────────────────────────────────────

    def _mutate(self, mutation_type: int, key: Key, param: bytes) -> AsyncPipeline:
        self._commands.append(
            pb2.PipelineCommand(
                mutate=pb2.PipelineMutateCommand(
                    mutation_type=mutation_type,
                    key=pb2.Key(packed=key.pack()),
                    param=param,
                )
            )
        )
        return self

    def add(self, key: Key, delta: int) -> AsyncPipeline:
        """Atomically add *delta* to the 8-byte little-endian integer at *key*."""
        return self._mutate(1, key, delta.to_bytes(8, "little", signed=True))

    def bit_and(self, key: Key, mask: bytes | Value) -> AsyncPipeline:
        """Atomically bitwise-AND the value at *key* with *mask*."""
        return self._mutate(2, key, mask.value if isinstance(mask, Value) else bytes(mask))

    def bit_or(self, key: Key, operand: bytes | Value) -> AsyncPipeline:
        """Atomically bitwise-OR the value at *key* with *operand*."""
        return self._mutate(3, key, operand.value if isinstance(operand, Value) else bytes(operand))

    def bit_xor(self, key: Key, operand: bytes | Value) -> AsyncPipeline:
        """Atomically bitwise-XOR the value at *key* with *operand*."""
        return self._mutate(4, key, operand.value if isinstance(operand, Value) else bytes(operand))

    def append_if_fits(self, key: Key, suffix: bytes | Value) -> AsyncPipeline:
        """Atomically append *suffix* to the value at *key* if it fits."""
        return self._mutate(5, key, suffix.value if isinstance(suffix, Value) else bytes(suffix))

    def atomic_max(self, key: Key, candidate: bytes | Value) -> AsyncPipeline:
        """Atomically set *key* to the lex max of its value and *candidate*."""
        return self._mutate(
            6, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    def atomic_min(self, key: Key, candidate: bytes | Value) -> AsyncPipeline:
        """Atomically set *key* to the lex min of its value and *candidate*."""
        return self._mutate(
            7, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    def set_versionstamped_key(self, key: Key, value: bytes | Value) -> AsyncPipeline:
        """Set *key* (containing a versionstamp placeholder) to *value*."""
        return self._mutate(8, key, value.value if isinstance(value, Value) else bytes(value))

    def set_versionstamped_value(self, key: Key, value: bytes | Value) -> AsyncPipeline:
        """Set *key* to *value* (which contains a versionstamp placeholder)."""
        return self._mutate(9, key, value.value if isinstance(value, Value) else bytes(value))

    def byte_max(self, key: Key, candidate: bytes | Value) -> AsyncPipeline:
        """Atomically set *key* to the byte-wise max of its value and *candidate*."""
        return self._mutate(
            11, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    def byte_min(self, key: Key, candidate: bytes | Value) -> AsyncPipeline:
        """Atomically set *key* to the byte-wise min of its value and *candidate*."""
        return self._mutate(
            10, key, candidate.value if isinstance(candidate, Value) else bytes(candidate)
        )

    def compare_and_clear(self, key: Key, expected: bytes | Value) -> AsyncPipeline:
        """Clear *key* if its current value equals *expected*; otherwise no-op."""
        return self._mutate(
            12, key, expected.value if isinstance(expected, Value) else bytes(expected)
        )

    def commit(self) -> AsyncPipeline:
        """Explicitly commit at this position (optional)."""
        self._commands.append(pb2.PipelineCommand(commit=pb2.PipelineCommitCommand()))
        return self

    async def execute(self) -> list[PipelineResult]:
        """Execute the pipeline asynchronously."""
        resp = await self._stub.ExecutePipeline(pb2.ExecutePipelineRequest(commands=self._commands))
        return _decode_results(resp.results)
