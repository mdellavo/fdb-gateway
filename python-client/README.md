# fdb-gateway Python client

Sync and asyncio Python client for [fdb-gateway](../README.md). Keys are FDB tuples (`Key([...])`), encoded client-side with `fdb.tuple`.

## Usage

```bash
cd python-client
pip install -e .
bash scripts/generate_proto.sh   # gRPC stubs are gitignored; generate after checkout
```

`FdbGatewayClient(address, *, credentials=None, token=None)` — `credentials` accepts a `grpc.ChannelCredentials` for TLS; `token` accepts a JWT string sent as `Authorization: Bearer <token>` on every call.

```python
from fdb_gateway import FdbGatewayClient, Key, Value

with FdbGatewayClient("localhost:50051") as client:

    # Write
    with client.start_transaction() as tr:
        tr.set([
            (Key(["users", 42, "name"]), Value(b"Alice")),
            (Key(["users", 42, "age"]),  Value(b"\x1e")),
        ])

    # Read
    with client.start_transaction() as tr:
        results = tr.get([Key(["users", 42, "name"])])
        print(results[0][1].value)  # b"Alice"

    # Range scan (transparent pagination)
    with client.start_transaction() as tr:
        for key, val in tr.get_range(Key(["users"]), Key(["users\x00"])):
            print(key, val.value)

```

**Deleting data** — remove individual keys, clear a key range, or clear all keys under a prefix:

```python
# Remove specific keys
with client.start_transaction() as tr:
    tr.delete([Key(["users", 42, "name"]), Key(["users", 42, "age"])])

# Clear all keys in [low, high)
with client.start_transaction() as tr:
    tr.clear_range(Key(["users", 42]), Key(["users", 43]))

# Clear all keys under a tuple prefix (equivalent to clear_range with strinc upper bound)
with client.start_transaction() as tr:
    tr.clear_range_prefix(Key(["users", 42]))
```

**`get_range_prefix`** — iterate all keys sharing a tuple prefix (shorthand for `get_range` with an auto-computed upper bound):

```python
with client.start_transaction() as tr:
    for key, val in tr.get_range_prefix(Key(["users", 42])):
        print(key, val.value)  # all Key(["users", 42, ...]) entries
```

Accepts the same `limit`, `descending`, `page_size`, and `snapshot` kwargs as `get_range`.

**Keyspace prefixes** — scope a transaction to a namespace so all keys are automatically prefixed:

```python
# All keys in this transaction are stored as Key(["users", ...])
with client.start_transaction(prefix="users") as tr:
    tr.set([
        (Key([42, "name"]), Value(b"Alice")),  # stored as Key(["users", 42, "name"])
        (Key([42, "age"]),  Value(b"\x1e")),   # stored as Key(["users", 42, "age"])
    ])

# Range scan within the keyspace — results have the prefix stripped
with client.start_transaction(prefix="users") as tr:
    for key, val in tr.get_range(Key([42]), Key([43])):
        print(key)  # Key([42, "name"]), Key([42, "age"]), ...

# prefix= also accepts a Key for multi-element prefixes
with client.start_transaction(prefix=Key(["app", "v2"])) as tr:
    tr.set([(Key(["counter"]), Value(b"\x01"))])
```

**FDB Tenants** — scope a transaction to an isolated FDB tenant (FDB 7.1+):

```python
# Tenant must already exist in the cluster
with client.start_transaction(tenant="myapp") as tr:
    tr.set([(Key(["k"]), Value(b"v"))])

# Combine tenant isolation with keyspace prefix
with client.start_transaction(prefix=Key(["users"]), tenant="myapp") as tr:
    tr.set([(Key([42, "name"]), Value(b"Alice"))])
```

The async client supports the same parameter: `await client.start_transaction(tenant="myapp")`.

**Pipeline** — bundle multiple operations into a single round-trip:

```python
from fdb_gateway import FdbGatewayClient, Key, Value, PipelineGetResult, PipelineGetRangeResult

with FdbGatewayClient("localhost:50051") as client:
    results = (
        client.pipeline()
        .set([(Key(["k1"]), Value(b"v1")), (Key(["k2"]), Value(b"v2"))])
        .get([Key(["k1"]), Key(["k2"])])
        .get_range(Key(["k"]), Key(["k\x00"]))
        .execute()   # single RPC; implicit commit
    )
    # results[0] → None                  (set)
    # results[1] → PipelineGetResult
    # results[2] → PipelineGetRangeResult
    # results[3] → None                  (implicit commit)

    get_result = results[1]
    assert isinstance(get_result, PipelineGetResult)
    print(get_result.results[0][1].value)  # b"v1"

    range_result = results[2]
    assert isinstance(range_result, PipelineGetRangeResult)
    for key, val in range_result.results:
        print(key, val.value)
```

An explicit `.commit()` call can be placed at any point to commit mid-pipeline. If omitted, the server commits automatically after the last command.

Pipeline supports all write operations: `set`, `delete`, `clear_range`, `clear_range_prefix`, all atomic mutations, and `get` / `get_range` (with optional `snapshot=True`).

**Async pipeline:**

```python
results = await client.pipeline() \
    .set([(Key(["k"]), Value(b"v"))]) \
    .get([Key(["k"])]) \
    .execute()
```

**Atomic mutations** — server-side operations that never conflict with each other:

```python
import struct

# Increment a little-endian 64-bit counter
with client.start_transaction() as tr:
    tr.add(Key(["hits"]), 1)   # delta is an int, auto-encoded as 8-byte LE

# Bitwise AND / OR / XOR
with client.start_transaction() as tr:
    tr.bit_and(Key(["mask"]), b"\x0f")
    tr.bit_or(Key(["flags"]), b"\x80")

# Clear the key only if its value matches
with client.start_transaction() as tr:
    tr.compare_and_clear(Key(["lock"]), b"expected")

# Pipeline: all mutations in one round-trip
results = (
    client.pipeline()
    .add(Key(["counter"]), 5)
    .bit_or(Key(["flags"]), b"\x01")
    .execute()
)
# results[0] → None (mutate, no payload)
# results[1] → None
# results[2] → None (implicit commit)
```

Available methods: `add`, `bit_and`, `bit_or`, `bit_xor`, `append_if_fits`, `atomic_max`, `atomic_min`, `byte_max`, `byte_min`, `compare_and_clear`, `set_versionstamped_key`, `set_versionstamped_value`.

**Snapshot reads** — skip conflict tracking for read-heavy workloads:

```python
# Snapshot get: concurrent writes to this key won't abort the transaction
tr = client.start_transaction()
results = tr.get([Key(["counter"])], snapshot=True)
tr.commit()

# Snapshot range scan
tr = client.start_transaction()
for key, val in tr.get_range(Key(["a"]), Key(["z"]), snapshot=True):
    print(key, val.value)
tr.commit()

# Snapshot in a pipeline
results = (
    client.pipeline()
    .get([Key(["counter"])], snapshot=True)
    .get_range(Key(["a"]), Key(["z"]), snapshot=True)
    .execute()
)
```

**Mapped range** — scan a primary range and fetch a secondary range for each entry in one FDB round-trip (FDB 7.1+ secondary-index pattern):

```python
import fdb.tuple as fdb_tuple

# Data layout:
#   ("data",  ns, id) → value bytes   ← data table
#   ("index", ns, id) → b""           ← index table
#
# Mapper: for each index key ("index", ns, id), fetch all keys under ("data", ns, id, ...)
mapper = fdb_tuple.pack(("data", ns, "{K[2]}", "{...}"))
low  = Key(["index", ns])
high = Key(["index", ns + "\x00"])

with client.start_transaction() as tr:
    for mkv in tr.get_mapped_range(low, high, mapper):
        _, _, i = mkv.key          # index key: ("index", ns, i)
        dk, dv = mkv.mapped[0]    # secondary row
        print(i, dv.value)
```

`get_mapped_range(low, high, mapper, *, limit=0, descending=False, page_size=1000, snapshot=False)` — yields `MappedKeyValue` instances with `key`, `value`, `begin_range` (bytes), `end_range` (bytes), and `mapped` (list of `(Key, Value)` pairs). Snapshot mode is **not** supported by FDB for mapped ranges.

The async client exposes the same method as an async generator:

```python
async with await client.start_transaction() as tr:
    async for mkv in tr.get_mapped_range(low, high, mapper):
        _, _, i = mkv.key
        dk, dv = mkv.mapped[0]
```

**Per-transaction metrics** — `commit()` returns read/write counts and latency:

```python
tr = client.start_transaction()
tr.set([(Key(["k"]), Value(b"v"))])
tr.get([Key(["k"])])
metrics = tr.commit()
# metrics.keys_written == 1, metrics.keys_read == 1
# metrics.commit_latency_ms > 0, metrics.conflict_retries == 0
# metrics.versionstamp — 10-byte bytes (8-byte commit version + 2-byte batch), None for read-only
```

**`@transactional`** — creates a transaction, commits, retries on FDB conflict:

```python
@client.transactional
def increment(tr, key):
    result = tr.get([key])[0][1]
    n = int.from_bytes(result.value, "big") if result else 0
    tr.set([(key, Value((n + 1).to_bytes(8, "big")))])

increment(Key(["counter"]))

# Pass an existing transaction to compose decorated functions
@client.transactional
def write_two(tr, ns):
    increment(tr, Key([ns, "a"]))  # reuses tr, no extra transaction
    increment(tr, Key([ns, "b"]))
```

**Async client:**

```python
from fdb_gateway import AsyncFdbGatewayClient, Key, Value

async with AsyncFdbGatewayClient("localhost:50051") as client:
    async with await client.start_transaction() as tr:
        await tr.set([(Key(["k"]), Value(b"v"))])
        results = await tr.get([Key(["k"])])

    async with await client.start_transaction() as tr:
        async for key, val in tr.get_range(Key(["prefix"]), Key(["prefix\x00"])):
            print(key, val.value)

    # Async pipeline
    results = await client.pipeline() \
        .set([(Key(["k"]), Value(b"v"))]) \
        .get([Key(["k"])]) \
        .execute()
```

**TLS + JWT:**

```python
import grpc
from fdb_gateway import FdbGatewayClient

creds = grpc.ssl_channel_credentials(open("certs/ca.crt", "rb").read())
with FdbGatewayClient("localhost:50051", credentials=creds, token="<jwt>") as client:
    ...
```

**`ping()`** — measure round-trip latency to the gateway:

```python
with FdbGatewayClient("localhost:50051") as client:
    latency = client.ping()   # returns round-trip time in seconds
    print(f"gateway latency: {latency * 1000:.1f} ms")
```

**`watch(key)`** — block until the watched key changes in FDB (eliminates polling):

```python
import threading

client = FdbGatewayClient("localhost:50051")

# Blocking watch — returns when the key is set, cleared, or overwritten
client.watch(Key(["flag"]))

# Background watch with a timeout
fired = threading.Event()

def do_watch():
    client.watch(Key(["flag"]))
    fired.set()

t = threading.Thread(target=do_watch, daemon=True)
t.start()
fired.wait(timeout=30)   # False → timed out, True → key changed

# Tenant-scoped watch
client.watch(Key(["flag"]), tenant="myapp")
```

Async variant:

```python
import asyncio

async with AsyncFdbGatewayClient("localhost:50051") as ac:
    # Cancel by racing with asyncio.wait_for
    await asyncio.wait_for(ac.watch(Key(["flag"])), timeout=30)
```

The gateway internally creates and commits a short-lived transaction to register the watch, then delivers a single notification when the key is set, cleared, or overwritten by any transaction.

**Transaction options** — pass FDB transaction option flags at `start_transaction()` time:

```python
# Lower priority so this transaction yields to interactive workloads
with client.start_transaction(transaction_options={"priority_batch": True}) as tr:
    tr.set([(Key(["k"]), Value(b"v"))])

# Accept a potentially stale read version for lower GRV latency
with client.start_transaction(transaction_options={"causal_read_risky": True}) as tr:
    results = tr.get([Key(["counter"])])

# Tag the transaction and set a 5-second timeout
with client.start_transaction(transaction_options={
    "tags": ["background-job"],
    "timeout_ms": 5000,
}) as tr:
    ...
```

Async variant: `await client.start_transaction(transaction_options={...})` accepts the same dict.

Supported keys: `causal_read_risky`, `read_your_writes_disable`, `next_write_no_write_conflict_range`, `access_system_keys`, `read_system_keys`, `priority_batch`, `priority_system_immediate`, `snapshot_ryw_enable`, `snapshot_ryw_disable`, `used_during_commit_protection_disable`, `lock_aware`, `read_lock_aware`, `timeout_ms` (int), `retry_limit` (int), `max_retry_delay_ms` (int), `size_limit` (int), `tags` (list[str]).

**Read-version pinning** — share a consistent snapshot across multiple transactions without extra round-trips to the sequencer:

```python
# Capture the current read version
with client.start_transaction() as tr:
    version = tr.get_read_version()

# Pin a second transaction to the same version — both see identical data
with client.start_transaction() as tr:
    tr.set_read_version(version)
    results = tr.get([Key(["counter"])])
```

`get_read_version()` forces a GRV fetch from the FDB sequencer if needed and returns the version as an `int`. `set_read_version(version)` bypasses the sequencer — the transaction sees the database exactly as it was at that version.

Async variant:

```python
async with await client.start_transaction() as tr:
    version = await tr.get_read_version()

async with await client.start_transaction() as tr:
    await tr.set_read_version(version)
    results = await tr.get([Key(["counter"])])
```

**Custom encoders** — convert application types to keys/values without a separate serialization step, analogous to the `default=` argument of `json.dumps`:

```python
import datetime

# Value: encode any type by providing a default= encoder that returns bytes
now = datetime.datetime.now(datetime.UTC)
v = Value(now, default=lambda dt: dt.isoformat().encode())
# v.value == b"2024-01-15T12:00:00+00:00"

# Key: encode elements that include non-native types
# Natively supported types (bytes, str, int, float, bool, None, uuid.UUID) pass through unchanged;
# everything else goes through the default= encoder.
key = Key(["events", now], default=lambda dt: dt.isoformat())
key.pack()  # equivalent to Key(["events", "2024-01-15T12:00:00+00:00"]).pack()

# Works with any application type
from dataclasses import dataclass

@dataclass
class UserId:
    tenant: str
    uid: int

def encode_user_id(obj):
    if isinstance(obj, UserId):
        return f"{obj.tenant}:{obj.uid}"
    raise TypeError(f"Cannot encode {type(obj).__name__}")

key = Key(["users", UserId("acme", 42)], default=encode_user_id)
key.pack()  # Key(["users", "acme:42"]).pack()
```
