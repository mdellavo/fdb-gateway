# fdb-gateway

A gRPC gateway for [FoundationDB](https://www.foundationdb.org/) written in Rust (Tokio + Tonic). Clients interact with FDB through a stateful transaction API without needing the FDB client library installed locally.

## How it works

```
TypeScript/Python/Rust client  ──gRPC / gRPC-Web──►  fdb-gateway (Rust)  ──FDB C API──►  FoundationDB
Browser / curl                 ──HTTP+JSON────────►  (same port or HTTP_ADDR)
```

The gateway holds server-side FDB transactions identified by UUID. Clients open a transaction, perform reads/writes using that ID, then commit or roll back. Keys use [FDB tuple encoding](https://github.com/apple/foundationdb/blob/main/design/tuple.md) for lexicographic ordering — the gateway treats them as opaque bytes.

Three wire protocols are supported on the same binary:
- **gRPC** (default, HTTP/2 + binary protobuf) — for Rust/Python/TypeScript clients and grpcurl
- **gRPC-Web** (same port, HTTP/1.1-compatible) — for browsers and HTTP/1.1-only proxies
- **HTTP+JSON** (optional `HTTP_ADDR` port) — plain REST+JSON for curl, scripts, and environments without gRPC tooling

## Quick start

```bash
# Build images (once, or after any code change)
docker compose build

# Start FDB + gateway + Jaeger
docker compose up
```

Services started:

| Service | Address | Description |
|---|---|---|
| Gateway (gRPC / gRPC-Web) | `localhost:50051` | Primary API endpoint |
| Gateway (HTTP+JSON) | `localhost:8080` | Plain REST+JSON transcoding endpoint |
| Prometheus | `localhost:9092` | Metrics scraper |
| Grafana | `localhost:3000` | Dashboards (user: `admin`, password: `admin`) |
| Jaeger UI | `localhost:16686` | Distributed traces |

## Clients

Three client libraries are provided. All support the same feature set: transactions, range scans, mapped-range scans (secondary-index lookups), keyspace prefixes, pipeline (batch) transactions, snapshot reads, atomic mutations, read-version pinning, key watches, per-transaction metrics, TLS, mTLS, JWT auth, and message compression (gzip/zstd). The gateway also exposes gRPC-Web on the same port and an optional HTTP+JSON endpoint for curl/browser access.

### TypeScript / Node.js

```bash
cd typescript-client
npm install
```

```typescript
import { FdbGatewayClient, Key, Value } from "fdb-gateway-client";

const client = FdbGatewayClient.connect("localhost:50051");

// Write
const tr = await client.begin();
await tr.set([
  [Key.pack("users", 42, "name"), new Value("Alice")],
  [Key.pack("users", 42, "age"),  new Value("30")],
]);
await tr.commit();

// Read
const tr2 = await client.begin();
const [name] = await tr2.get([Key.pack("users", 42, "name")]);
await tr2.commit();
console.log(name?.toString()); // "Alice"

// Range scan
const tr3 = await client.begin();
for await (const [key, val] of tr3.getRange(Key.pack("users"), Key.pack("users\x00"))) {
  console.log(key.unpack(), val.toString());
}
await tr3.commit();

client.close();
```

**Deleting data** — remove individual keys, clear a key range, or clear all keys under a prefix:

```typescript
// Remove specific keys
const tr = await client.begin();
await tr.delete([Key.pack("users", 42, "name"), Key.pack("users", 42, "age")]);
await tr.commit();

// Clear all keys in [low, high)
const tr2 = await client.begin();
await tr2.clearRange(Key.pack("users", 42), Key.pack("users", 43));
await tr2.commit();

// Clear all keys under a tuple prefix (equivalent to clearRange with strinc upper bound)
const tr3 = await client.begin();
await tr3.clearRangePrefix(Key.pack("users", 42));
await tr3.commit();
```

**`getRangePrefix`** — iterate all keys sharing a tuple prefix (shorthand for `getRange` with an auto-computed upper bound):

```typescript
const tr = await client.begin();
for await (const [key, val] of tr.getRangePrefix(Key.pack("users", 42))) {
  console.log(key.unpack(), val.toString()); // all ("users", 42, ...) keys
}
await tr.commit();
```

Accepts the same `limit`, `descending`, `pageSize`, and `snapshot` options as `getRange`.

**Keyspace prefixes** — scope a transaction to a namespace so all keys are automatically prefixed:

```typescript
// All keys in this transaction are stored as ("users", ...)
const tr = await client.begin({ prefix: Key.pack("users") });
await tr.set([
  [Key.pack(42, "name"), new Value("Alice")],  // stored as ("users", 42, "name")
  [Key.pack(42, "age"),  new Value("30")],     // stored as ("users", 42, "age")
]);
await tr.commit();

// Range scan within the keyspace — bounds and results are prefix-relative
const tr2 = await client.begin({ prefix: Key.pack("users") });
for await (const [key, val] of tr2.getRange(Key.pack(42), Key.pack(43))) {
  console.log(key.unpack()); // [42, "name"], [42, "age"], ...
}
await tr2.commit();
```

**FDB Tenants** — scope a transaction to an isolated FDB tenant (FDB 7.1+):

```typescript
// Tenant must already exist in the cluster
const tr = await client.begin({ tenant: "myapp" });
await tr.set([[Key.pack("k"), new Value("v")]]);
await tr.commit();

// Combine tenant isolation with keyspace prefix
const tr2 = await client.begin({ prefix: Key.pack("users"), tenant: "myapp" });
await tr2.set([[Key.pack(42, "name"), new Value("Alice")]]);
await tr2.commit();
```

**`transactional` helper** — commits on success, rolls back on error, retries on FDB conflict:

```typescript
await client.transactional(async (tr) => {
  const [val] = await tr.get([Key.pack("counter")]);
  const n = val ? parseInt(val.toString()) : 0;
  await tr.set([[Key.pack("counter"), new Value(String(n + 1))]]);
  await tr.commit();
});
```

**Pipeline** — bundle multiple operations into a single round-trip:

```typescript
const results = await client
  .pipeline()
  .set([[Key.pack("k1"), new Value("v1")], [Key.pack("k2"), new Value("v2")]])
  .get([Key.pack("k1"), Key.pack("k2")])
  .execute(); // implicit commit

// results[0].kind === "set"
// results[1].kind === "get", results[1].values[0]?.toString() === "v1"
// results[2].kind === "commit"
```

Pipeline supports all write operations: `set`, `delete`, `clearRange`, `clearRangePrefix`, all atomic mutations, and `getRange` / `get` (with optional `snapshot: true`). An explicit `.commit()` can be placed anywhere in the chain; if omitted the server commits after the last command.

**Atomic mutations** — server-side operations that never conflict with each other:

```typescript
// Increment a little-endian 64-bit counter
const tr = await client.begin();
await tr.add(Key.pack("hits"), 1n);
await tr.commit();

// Bitwise AND / OR / XOR
await tr.bitAnd(key, Buffer.from([0x0f]));
await tr.bitOr(key, Buffer.from([0x80]));

// Clear the key only if its value matches
await tr.compareAndClear(key, Buffer.from("expected"));

// Pipeline: all mutations are sent in one round-trip
const results = await client.pipeline()
  .add(Key.pack("counter"), 5n)
  .bitOr(Key.pack("flags"), Buffer.from([0x01]))
  .execute();
// results[0] → { kind: "mutate" }
// results[1] → { kind: "mutate" }
// results[2] → { kind: "commit" }
```

Available methods: `add` (8-byte LE int), `bitAnd`, `bitOr`, `bitXor`, `appendIfFits`, `atomicMax`, `atomicMin`, `byteMax`, `byteMin`, `compareAndClear`, `setVersionstampedKey`, `setVersionstampedValue`.

**Snapshot reads** — skip conflict tracking for read-heavy workloads:

```typescript
// Snapshot get: concurrent writes to this key won't abort the transaction
const tr = await client.begin();
const [val] = await tr.get([Key.pack("counter")], { snapshot: true });
await tr.commit();

// Snapshot range scan
const tr2 = await client.begin();
for await (const [key, val] of tr2.getRange(low, high, { snapshot: true })) {
  console.log(key.unpack(), val.toString());
}
await tr2.commit();

// Snapshot in a pipeline
const results = await client
  .pipeline()
  .get([Key.pack("counter")], { snapshot: true })
  .getRange(low, high, { snapshot: true })
  .execute();
```

**Mapped range** — scan a primary range and fetch a secondary range for each entry in one FDB round-trip (FDB 7.1+ secondary-index pattern):

```typescript
import { packTuple } from "fdb-gateway-client";

// Data layout:
//   ("data",  ns, id) → value bytes   ← data table
//   ("index", ns, id) → ""            ← index table
//
// Mapper: for each index key ("index", ns, id), fetch all keys under ("data", ns, id, ...)
const mapper = Buffer.from(packTuple(["data", ns, "{K[2]}", "{...}"]));
const low  = Key.pack("index", ns);
const high = Key.pack("index", ns + "\x00");

const tr = await client.begin();
for await (const mkv of tr.getMappedRange(low, high, mapper)) {
  const [, , id] = mkv.key.unpack();       // index key: ("index", ns, id)
  const [dataKey, dataVal] = mkv.mapped[0]; // secondary row
  console.log(id, dataVal.toString());
}
await tr.commit();
```

`getMappedRange(low, high, mapper, opts?)` accepts the same `limit`, `descending`, `pageSize` options as `getRange`. The `mapper` is a FDB-tuple-encoded byte sequence with `{K[N]}` placeholders (substituted from the primary key) and a `{...}` suffix (scan all sub-keys). Snapshot mode is **not** supported by FDB for mapped ranges.

**Per-transaction metrics** — `commit()` returns read/write counts and latency:

```typescript
const tr = await client.begin();
await tr.set([[Key.pack("k"), new Value("v")]]);
const [val] = await tr.get([Key.pack("k")]);
const metrics = await tr.commit();
// metrics.keysWritten === 1, metrics.keysRead === 1
// metrics.commitLatencyMs > 0, metrics.conflictRetries === 0
// metrics.versionstamp — 10-byte Buffer (8-byte commit version + 2-byte batch), null for read-only
```

**TLS + JWT:**

```typescript
import * as fs from "fs";

const client = FdbGatewayClient.connect("localhost:50051", {
  tlsCa: fs.readFileSync("certs/ca.crt"),
  token: "<jwt>",
});
```

**`ping()`** — measure round-trip latency to the gateway:

```typescript
const latencyMs = await client.ping();
console.log(`gateway latency: ${latencyMs.toFixed(1)} ms`);
```

**`watch(key)`** — resolve when the watched key changes in FDB (eliminates polling):

```typescript
// Wait indefinitely for the key to change
await client.watch(Key.pack("flag"));
// key has changed — re-read it

// Cancel by racing with a timeout
await Promise.race([
  client.watch(Key.pack("flag")),
  new Promise((_, reject) =>
    setTimeout(() => reject(new Error("timeout")), 30_000),
  ),
]);

// Tenant-scoped watch
await client.watch(Key.pack("flag"), { tenant: "myapp" });
```

The gateway internally creates and commits a short-lived transaction to register the watch, then delivers a single notification when the key is set, cleared, or overwritten by any transaction.

**Transaction options** — pass FDB transaction option flags at `begin()` time for fine-grained latency / consistency trade-offs:

```typescript
// Lower priority so this transaction yields to interactive workloads
const tr = await client.begin({
  transactionOptions: { priorityBatch: true },
});
await tr.commit();

// Accept a potentially stale read version for lower GRV latency
const tr2 = await client.begin({
  transactionOptions: { causalReadRisky: true },
});
const [val] = await tr2.get([Key.pack("counter")]);
await tr2.commit();

// Tag the transaction for tracing, set a 5-second timeout
const tr3 = await client.begin({
  transactionOptions: {
    tags: ["background-job"],
    timeoutMs: 5000,
  },
});
await tr3.commit();
```

All `transactionOptions` fields are optional. Supported flags: `causalReadRisky`, `readYourWritesDisable`, `nextWriteNoWriteConflictRange`, `accessSystemKeys`, `readSystemKeys`, `priorityBatch`, `prioritySystemImmediate`, `snapshotRywEnable`, `snapshotRywDisable`, `usedDuringCommitProtectionDisable`, `lockAware`, `readLockAware`, `timeoutMs`, `retryLimit`, `maxRetryDelayMs`, `sizeLimit`, `tags`.

**Read-version pinning** — share a consistent snapshot across multiple transactions without extra round-trips to the sequencer:

```typescript
// Capture the current read version
const tr1 = await client.begin();
const version = await tr1.getReadVersion();
await tr1.rollback();

// Pin a second transaction to the same version — both see identical data
const tr2 = await client.begin();
await tr2.setReadVersion(version);
const [val] = await tr2.get([Key.pack("counter")]);
await tr2.rollback();
```

`getReadVersion()` forces a GRV fetch from the FDB sequencer if needed and returns the version as a `number`. `setReadVersion(version)` bypasses the sequencer entirely — the transaction sees the database exactly as it was at that version.

**Custom encoders** — convert application types to keys/values without a separate serialization step, analogous to the `default=` argument of `JSON.stringify`:

```typescript
// Value: encode any type by providing an encoder function
const v = Value.encode(new Date(), (d) => Buffer.from(d.toISOString()));
v.toString(); // "2024-01-15T12:00:00.000Z"

// Key: encode mixed arrays that include non-native types
// Native TupleItems (string, bigint, number, boolean, Buffer, null) pass through unchanged;
// everything else goes through the encoder.
class EventId { constructor(readonly id: bigint, readonly ts: Date) {} }
const ev = new EventId(42n, new Date("2024-01-15"));

const key = Key.encode(
  ["events", ev],
  (item) => {
    const e = item as EventId;
    return `${e.id}:${e.ts.toISOString()}`;
  },
);
// stored as Key.pack("events", "42:2024-01-15T00:00:00.000Z")
```

### Python

```bash
cd python-client
pip install -e .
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

### Rust

Add to `Cargo.toml`:

```toml
[dependencies]
fdb-gateway-client = { path = "client" }
```

```rust
use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value, RangeOptions};
use futures::StreamExt;

#[tokio::main]
async fn main() -> fdb_gateway_client::Result<()> {
    let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;

    // Write — tuple keys sort correctly across all component types
    let mut tr = client.begin().await?;
    tr.set(&[
        (Key::from_tuple(("users", 42i64, "name")), Value::from("Alice")),
        (Key::from_tuple(("users", 42i64, "age")),  Value::from("30")),
    ]).await?;
    tr.commit().await?;

    // Read
    let mut tr = client.begin().await?;
    let vals = tr.get(&[Key::from_tuple(("users", 42i64, "name"))]).await?;
    println!("{:?}", vals[0]); // Some(Value("Alice"))
    tr.commit().await?;

    // Range scan over all keys under ("users",)
    let mut tr = client.begin().await?;
    let mut stream = tr.get_range(
        Key::from_tuple(("users",)),
        Key::from_tuple(("users\x00",)),
        RangeOptions::default(),
    ).await?;
    while let Some(item) = stream.next().await {
        let (key, val) = item?;
        let (_, id, field): (String, i64, String) = key.unpack_tuple().unwrap();
        println!("{id}/{field} = {}", val.as_bytes().escape_ascii());
    }
    tr.commit().await?;

    // Pipeline — one round-trip
    let results = client
        .pipeline()
        .set(&[(Key::from_tuple(("k1",)), Value::from("v1"))])
        .get(&[Key::from_tuple(("k1",))])
        .execute()
        .await?;

    Ok(())
}
```

**Deleting data** — remove individual keys, clear a key range, or clear all keys under a prefix:

```rust
// Remove specific keys
let mut tr = client.begin().await?;
tr.delete(&[Key::from_tuple(("users", 42i64, "name")), Key::from_tuple(("users", 42i64, "age"))]).await?;
tr.commit().await?;

// Clear all keys in [low, high)
let mut tr = client.begin().await?;
tr.clear_range(Key::from_tuple(("users", 42i64)), Key::from_tuple(("users", 43i64))).await?;
tr.commit().await?;

// Clear all keys under a tuple prefix
let mut tr = client.begin().await?;
tr.clear_range_prefix(Key::from_tuple(("users", 42i64))).await?;
tr.commit().await?;
```

**`get_range_prefix`** — stream all keys sharing a tuple prefix (shorthand for `get_range` with a strinc upper bound):

```rust
let mut tr = client.begin().await?;
let mut stream = tr.get_range_prefix(
    Key::from_tuple(("users", 42i64)),
    RangeOptions::default(),
).await?;
while let Some((key, val)) = stream.next().await.transpose()? {
    let (_, id, field): (String, i64, String) = key.unpack_tuple().unwrap();
    println!("{id}/{field} = {:?}", val);
}
tr.commit().await?;
```

**Atomic mutations** — server-side operations that never conflict with each other:

```rust
// Increment a little-endian 64-bit counter (delta: i64)
let mut tr = client.begin().await?;
tr.add(Key::from_tuple(("hits",)), 1).await?;
tr.commit().await?;

// Bitwise AND / OR / XOR
tr.bit_and(key.clone(), Value::from([0x0fu8].as_ref())).await?;
tr.bit_or(key.clone(),  Value::from([0x80u8].as_ref())).await?;

// Clear the key only if its value matches
tr.compare_and_clear(key.clone(), Value::from("expected")).await?;

// Pipeline: all mutations in one round-trip
let results = client
    .pipeline()
    .add(Key::from_tuple(("counter",)), 5)
    .bit_or(Key::from_tuple(("flags",)), Value::from([0x01u8].as_ref()))
    .execute()
    .await?;
// results[0] → PipelineResult::Mutate
// results[1] → PipelineResult::Mutate
// results[2] → PipelineResult::Commit
```

Available methods: `add`, `bit_and`, `bit_or`, `bit_xor`, `append_if_fits`, `atomic_max`, `atomic_min`, `byte_max`, `byte_min`, `compare_and_clear`, `set_versionstamped_key`, `set_versionstamped_value`.

The pipeline also supports `set`, `delete`, `clear_range`, `clear_range_prefix`, `get`, and `get_range` (the latter two with optional snapshot). Chain any combination before calling `.execute().await?`.

**Snapshot reads** — skip conflict tracking for read-heavy workloads:

```rust
// Snapshot get: concurrent writes to this key won't abort the transaction
let mut tr = client.begin().await?;
let vals = tr.get_snapshot(&[Key::from_tuple(("counter",))]).await?;
tr.commit().await?;

// Snapshot range scan via RangeOptions
let mut tr = client.begin().await?;
let mut stream = tr.get_range(
    Key::from_tuple(("a",)),
    Key::from_tuple(("z",)),
    RangeOptions { snapshot: true, ..Default::default() },
).await?;
while let Some((key, val)) = stream.next().await.transpose()? {
    println!("{:?} = {:?}", key, val);
}
tr.commit().await?;

// Snapshot in a pipeline
let results = client
    .pipeline()
    .get_snapshot(&[Key::from_tuple(("counter",))])
    .get_range(low, high, RangeOptions { snapshot: true, ..Default::default() })
    .execute()
    .await?;
```

**Mapped range** — scan a primary range and fetch a secondary range for each entry in one FDB round-trip (FDB 7.1+ secondary-index pattern):

```rust
use fdb_gateway_client::{MappedKeyValue, RangeOptions};
use foundationdb::tuple::pack as fdb_pack;
use futures::StreamExt;

// Data layout:
//   ("data",  ns, pk, "v") → value bytes   ← data table
//   ("index", ns, pk)      → b""           ← index table
//
// Mapper: for each index key ("index", ns, pk), fetch all keys under ("data", ns, pk, ...)
let mapper = bytes::Bytes::from(fdb_pack(&("data", ns.as_str(), "{K[2]}", "{...}")));
let low  = Key::from_tuple(("index", ns.as_str()));
let high = Key::from_tuple(("index", format!("{ns}\x00").as_str()));

let mut tr = client.begin().await?;
let stream = tr.get_mapped_range(low, high, mapper, RangeOptions::default()).await?;
futures::pin_mut!(stream);
while let Some(mkv) = stream.next().await {
    let mkv = mkv?;
    let (_, _, pk): (String, String, i32) = mkv.key.unpack_tuple()?;
    let (dk, dv) = &mkv.mapped[0];
    println!("{pk}: {}", String::from_utf8_lossy(dv.as_bytes()));
}
tr.commit().await?;
```

`get_mapped_range` returns a `MappedKeyValueStream`. Each `MappedKeyValue` has `key`, `value`, `begin_range`, `end_range` (all `Key`), and `mapped` (`Vec<(Key, Value)>`). The mapper format follows FDB's tuple-layer convention: `{K[N]}` is substituted with the N-th component of the primary key; `{...}` at the end means "all sub-keys under this prefix". Snapshot mode is **not** supported by FDB for mapped ranges.

The sync client exposes the same method, returning `Vec<MappedKeyValue>`:

```rust
use fdb_gateway_client::{FdbGatewayClient, RangeOptions};

let mut tr = client.begin()?;
let results = tr.get_mapped_range(low, high, mapper, RangeOptions::default())?;
tr.commit()?;
```

**Per-transaction metrics** — `commit()` returns read/write counts and latency:

```rust
let mut tr = client.begin().await?;
tr.set(&[(Key::from_tuple(("k",)), Value::from("v"))]).await?;
tr.get(&[Key::from_tuple(("k",))]).await?;
let metrics = tr.commit().await?;
// metrics.keys_written == 1, metrics.keys_read == 1
// metrics.commit_latency_ms > 0.0, metrics.conflict_retries == 0
// metrics.versionstamp — Some(10-byte Bytes): 8-byte commit version + 2-byte batch; None for read-only
```

**Keyspace prefixes** — scope a transaction to a namespace so all keys are automatically prefixed:

```rust
// All keys in this transaction are stored as ("users", ...)
let mut tr = client.begin_with_prefix(Key::from_tuple(("users",))).await?;
tr.set(&[
    (Key::from_tuple((42i64, "name")), Value::from("Alice")), // stored as ("users", 42, "name")
    (Key::from_tuple((42i64, "age")),  Value::from("30")),    // stored as ("users", 42, "age")
]).await?;
tr.commit().await?;

// Range scan within the keyspace — results have the prefix stripped
let mut tr = client.begin_with_prefix(Key::from_tuple(("users",))).await?;
let mut stream = tr.get_range(
    Key::from_tuple((42i64,)),
    Key::from_tuple((43i64,)),
    RangeOptions::default(),
).await?;
while let Some((key, val)) = stream.next().await.transpose()? {
    let (id, field): (i64, String) = key.unpack_tuple().unwrap();
    println!("{id}/{field} = {:?}", val);
}
tr.commit().await?;
```

The sync client exposes the same method: `client.begin_with_prefix(prefix: Key)`.

**FDB Tenants** — scope a transaction to an isolated FDB tenant (FDB 7.1+):

```rust
// Tenant must already exist in the cluster (created via fdbcli "tenant create myapp")
let mut tr = client.begin_with_tenant("myapp").await?;
tr.set(&[(Key::from_tuple(("k",)), Value::from("v"))]).await?;
tr.commit().await?;

// Combine tenant isolation with keyspace prefix
let mut tr = client.begin_with_prefix_and_tenant(Key::from_tuple(("users",)), "myapp").await?;
tr.set(&[(Key::from_tuple((42i64,)), Value::from("Alice"))]).await?;
tr.commit().await?;
```

The sync client exposes the same methods: `begin_with_tenant(tenant)` and `begin_with_prefix_and_tenant(prefix, tenant)`.

**`transactional` helper** — retries on FDB conflict:

```rust
client.transactional(|mut tr| async move {
    tr.set(&[(Key::from_tuple(("counter",)), Value::from("1"))]).await?;
    tr.commit().await
}).await?;
```

**Key encoding — tuple layer:**

`Key::from_tuple` encodes a Rust tuple with the [FDB tuple layer](https://github.com/apple/foundationdb/blob/main/design/tuple.md), producing bytes that sort correctly for prefix scans and range queries. `Key::unpack_tuple` is the inverse.

```rust
use fdb_gateway_client::Key;

// Composite key from any mix of types
let key = Key::from_tuple(("users", 42i64, "profile"));

// Decode back to typed components
let (ns, id, field): (String, i64, String) = key.unpack_tuple().unwrap();

// Range: all keys under ("metrics", 2024)
let low  = Key::from_tuple(("metrics", 2024i64));
let high = Key::from_tuple(("metrics", 2025i64));

// Standalone pack/unpack via the tuple module
use fdb_gateway_client::tuple;
let bytes = tuple::pack(("events", 42i64, true));
let (ns, id, flag): (String, i64, bool) = tuple::unpack(&bytes).unwrap();
```

Supported component types: `&str`/`String`, `i8`–`i64`, `u8`–`u64`, `f32`, `f64`, `bool`, `&[u8]`/`Vec<u8>`, and nested tuples up to 13 elements. Raw byte keys are still accepted via `Key::from(bytes)`.

**Custom encoders** — convert application types to keys/values without a separate serialization step, analogous to the `default=` argument of Python's `json.dumps`:

```rust
use fdb_gateway_client::{Key, Value};

// Value: encode any type via a closure that returns anything Into<Bytes>
let value = Value::encode_with(
    chrono::Utc::now(),
    |dt| dt.to_rfc3339().into_bytes(),
);

// Key: encode a value whose components include custom types by packing them inside the closure
use fdb_gateway_client::tuple::pack;

struct EventId { tenant: String, id: i64 }

let ev = EventId { tenant: "acme".into(), id: 42 };
let key = Key::encode_with(
    ("events", ev),
    |(prefix, e)| pack((prefix, e.tenant.as_str(), e.id)),
);
// equivalent to Key::from_tuple(("events", "acme", 42i64))
```

**Sync wrapper** (for non-async contexts):

```rust
use fdb_gateway_client::{FdbGatewayClient, Key, Value};

let client = FdbGatewayClient::connect("http://localhost:50051").unwrap();
let mut tr = client.begin().unwrap();
tr.set(&[(Key::from_tuple(("k",)), Value::from("v"))]).unwrap();
tr.commit().unwrap();
```

**TLS + JWT:**

```rust
let client = AsyncFdbGatewayClient::connect_tls(
    "https://localhost:50051",
    include_bytes!("../../certs/ca.crt"),
).await?
.with_token("<jwt>");
```

**`ping()`** — measure round-trip latency to the gateway:

```rust
let latency: std::time::Duration = client.ping().await?;
println!("gateway latency: {:.1} ms", latency.as_secs_f64() * 1000.0);
```

The sync client exposes the same method synchronously: `client.ping() -> Result<Duration>`.

**`watch(key)`** — resolve when the watched key changes in FDB (eliminates polling):

```rust
// Async — awaits until the key is set, cleared, or overwritten
client.watch(Key::from_tuple(("flag",))).await?;
// key has changed — re-read it

// With tenant
client.watch_with_tenant(Key::from_tuple(("flag",)), "myapp").await?;

// Cancel by racing with a timeout
tokio::time::timeout(
    std::time::Duration::from_secs(30),
    client.watch(Key::from_tuple(("flag",))),
).await??;
```

The sync client exposes the same methods: `client.watch(key) -> Result<()>` and `client.watch_with_tenant(key, tenant) -> Result<()>`.

The gateway internally creates and commits a short-lived transaction to register the watch, then delivers a single notification when the key is set, cleared, or overwritten by any transaction.

**Transaction options** — pass FDB transaction option flags when opening a transaction:

```rust
use fdb_gateway_client::FdbTransactionOptions;

// Lower priority so this transaction yields to interactive workloads
let mut tr = client.begin_with_transaction_options(FdbTransactionOptions {
    priority_batch: true,
    ..Default::default()
}).await?;
tr.commit().await?;

// Accept a potentially stale read version for lower GRV latency
let mut tr = client.begin_with_transaction_options(FdbTransactionOptions {
    causal_read_risky: true,
    ..Default::default()
}).await?;
let [val] = tr.get(&[Key::from_tuple(("counter",))]).await?;
tr.commit().await?;

// Combine with prefix or tenant via begin_with_all()
let mut tr = client.begin_with_all(
    None,                               // tenant
    Some(Key::from_tuple(("users",))),  // prefix
    Some(FdbTransactionOptions {
        priority_batch: true,
        timeout_ms: Some(5000),
        tags: vec!["background".to_string()],
        ..Default::default()
    }),
).await?;
tr.commit().await?;
```

Available methods: `begin_with_transaction_options(opts)`, `begin_with_prefix_and_transaction_options(prefix, opts)`, `begin_with_tenant_and_transaction_options(tenant, opts)`, `begin_with_all(tenant, prefix, opts)`.

The sync client exposes the same methods synchronously.

**Read-version pinning** — share a consistent snapshot across multiple transactions without extra round-trips to the sequencer:

```rust
// Capture the current read version
let mut tr = client.begin().await?;
let version = tr.get_read_version().await?;
tr.rollback().await?;

// Pin a second transaction to the same version — both see identical data
let mut tr2 = client.begin().await?;
tr2.set_read_version(version).await?;
let vals = tr2.get(&[Key::from_tuple(("counter",))]).await?;
tr2.rollback().await?;
```

`get_read_version() -> Result<i64>` forces a GRV fetch from the FDB sequencer if needed. `set_read_version(version: i64)` bypasses the sequencer — the transaction sees the database exactly as it was at that version.

The sync client exposes the same methods: `tr.get_read_version() -> Result<i64>` and `tr.set_read_version(version) -> Result<()>`.

## Development

### Environment variables (gateway)

| Variable | Default | Description |
|---|---|---|
| `FDB_CLUSTER_FILE` | `/etc/foundationdb/fdb.cluster` | Path to FDB cluster file |
| `LISTEN_ADDR` | `0.0.0.0:50051` | gRPC listen address |
| `METRICS_ADDR` | `0.0.0.0:9090` | Prometheus `/metrics` HTTP listen address |
| `TLS_CERT_FILE` | _(unset)_ | Path to TLS certificate PEM. Must be set together with `TLS_KEY_FILE` to enable TLS. |
| `TLS_KEY_FILE` | _(unset)_ | Path to TLS private key PEM. |
| `TLS_CLIENT_CA_FILE` | _(unset)_ | Path to PEM CA that client certificates must be signed by. Requires `TLS_CERT_FILE`/`TLS_KEY_FILE`. When set, mTLS is enforced — clients that do not present a valid cert are rejected. |
| `JWT_SECRET` | _(unset)_ | HS256 signing secret. When set, every gRPC call must carry `Authorization: Bearer <token>`. |
| `JWT_AUDIENCE` | _(unset)_ | Expected `aud` claim. When set, tokens that do not include this audience are rejected. |
| `JWT_ISSUER` | _(unset)_ | Expected `iss` claim. When set, tokens from a different issuer are rejected. |
| `CB_ERROR_THRESHOLD` | `5` | FDB errors within the rolling window before the circuit trips to open. |
| `CB_WINDOW_SECS` | `10` | Duration of the rolling error window in seconds. |
| `CB_OPEN_SECS` | `30` | Seconds to stay open before probing (transitioning to half-open). |
| `RUST_LOG` | `info` | Log level (`trace`, `debug`, `info`, `warn`, `error`). Access log events use target `fdb_gateway::access` and can be filtered independently — e.g. `RUST_LOG=warn,fdb_gateway::access=info` to suppress all other output. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4317` | OpenTelemetry OTLP gRPC endpoint. Set to `http://jaeger:4317` when using the tracing Compose profile. |
| `OTEL_SERVICE_NAME` | `fdb-gateway` | Service name reported in distributed traces. |
| `OTEL_SDK_DISABLED` | `false` | Set `true` to disable distributed tracing entirely. |
| `HTTP_ADDR` | _(unset)_ | When set (e.g. `0.0.0.0:8080`), starts the HTTP+JSON transcoding server on this address. Reads the same `TLS_CERT_FILE`/`TLS_KEY_FILE`/`TLS_CLIENT_CA_FILE` env vars for TLS/mTLS. Leave unset to disable. |

### Access logs

Every RPC emits a structured `tracing::info!` event on completion with target `fdb_gateway::access`. The event includes:

| Field | Description |
|---|---|
| `method` | RPC name (`get`, `set`, `commit`, `get_range`, …) |
| `transaction_id` | UUID of the FDB transaction (`""` for stateless RPCs) |
| `keys_count` | Number of keys in the request (0 for range/pipeline/lifecycle RPCs) |
| `tenant` | FDB tenant name (`""` for the root keyspace) |
| `sub` | JWT `sub` claim of the caller (`"-"` when auth is disabled or the token has no `sub`) |
| `peer` | Client IP and port (`"-"` when ConnectInfo is not available) |
| `latency_ms` | End-to-end handler latency in milliseconds |
| `ok` | `true` on success, `false` on any gRPC error |
| `status_code` | `"ok"` on success, gRPC status description on error (e.g. `"not found"`) |

Example log line (default text format):
```
2025-01-01T00:00:00Z  INFO fdb_gateway::access: method="get" transaction_id="abc-123" keys_count=2 tenant="myapp" sub="alice" peer="-" latency_ms=0.82 ok=true status_code="ok"
```

To see only access logs (suppress all other output):
```bash
RUST_LOG=warn,fdb_gateway::access=info cargo run
```

To include access logs alongside normal gateway output:
```bash
RUST_LOG=info cargo run  # access logs included at INFO level
```

### TLS and mTLS

TLS is opt-in. Set both `TLS_CERT_FILE` and `TLS_KEY_FILE` to enable it; omit both for plaintext. Setting only one is an error.

The server uses rustls, which requires certificates to include a Subject Alternative Name (SAN). Generate self-signed dev certs with the included script:

```bash
bash scripts/gen-dev-certs.sh
# writes certs/ca.crt, certs/server.crt, certs/server.key,
#        certs/client.crt, certs/client.key  (certs/ is gitignored)
```

**One-way TLS** — server authenticates to client:

```bash
TLS_CERT_FILE=certs/server.crt TLS_KEY_FILE=certs/server.key cargo run
```

**Mutual TLS (mTLS)** — server also requires clients to present a certificate signed by a trusted CA:

```bash
TLS_CERT_FILE=certs/server.crt TLS_KEY_FILE=certs/server.key \
TLS_CLIENT_CA_FILE=certs/ca.crt cargo run
```

When `TLS_CLIENT_CA_FILE` is set, the server rejects any connection that does not present a valid client certificate.

Connect from the clients (one-way TLS):

```python
# Python
import grpc
from fdb_gateway import FdbGatewayClient
creds = grpc.ssl_channel_credentials(open("certs/ca.crt", "rb").read())
with FdbGatewayClient("localhost:50051", credentials=creds) as client: ...
```

```typescript
// TypeScript
import { FdbGatewayClient } from "fdb-gateway-client";
import * as fs from "fs";
const client = FdbGatewayClient.connect("localhost:50051", { tlsCa: fs.readFileSync("certs/ca.crt") });
```

```rust
// Rust
let client = AsyncFdbGatewayClient::connect_tls("https://localhost:50051", include_bytes!("../../certs/ca.crt")).await?;
```

Connect with mTLS (Rust client and CLI):

```rust
// Rust — present client cert + key alongside the CA
let client = AsyncFdbGatewayClient::connect_mtls(
    "https://localhost:50051",
    include_bytes!("../../certs/ca.crt"),
    include_bytes!("../../certs/client.crt"),
    include_bytes!("../../certs/client.key"),
).await?;
```

```bash
# CLI
fdb-gateway-cli \
  --tls-ca certs/ca.crt \
  --tls-cert certs/client.crt \
  --tls-key certs/client.key \
  ping
# or via environment variables:
# FDB_GATEWAY_CA=certs/ca.crt FDB_GATEWAY_CERT=certs/client.crt FDB_GATEWAY_KEY=certs/client.key
```

### JWT authentication

JWT auth is opt-in. Set `JWT_SECRET` to enable it; leave it unset to allow unauthenticated access. When enabled, every gRPC call must include an `Authorization: Bearer <token>` metadata header. Tokens are validated as HS256 JWTs with expiry (`exp`) checked on every request.

For defence-in-depth, also set `JWT_AUDIENCE` and `JWT_ISSUER` to reject tokens minted for other services that happen to share the same secret:

```bash
JWT_SECRET=mysecret JWT_AUDIENCE=fdb-gateway JWT_ISSUER=https://auth.example.com cargo run
```

Tokens that do not carry the expected `aud` or `iss` claims are rejected with `UNAUTHENTICATED`.

Generate a dev token:

```bash
pip install PyJWT  # or: pip install -e 'python-client[dev]'
JWT_SECRET=mysecret python scripts/gen-dev-token.py
JWT_SECRET=mysecret python scripts/gen-dev-token.py --ttl 86400 --sub alice
```

Start the gateway with auth enabled:

```bash
JWT_SECRET=mysecret cargo run
```

Pass the token from the clients:

```python
# Python (sync and async use the same kwargs)
with FdbGatewayClient("localhost:50051", token="<jwt>") as client: ...
# TLS + JWT
with FdbGatewayClient("localhost:50051", credentials=creds, token="<jwt>") as client: ...
```

```typescript
// TypeScript
const client = FdbGatewayClient.connect("localhost:50051", { token: "<jwt>" });
// TLS + JWT
const client = FdbGatewayClient.connect("localhost:50051", { tlsCa: fs.readFileSync("certs/ca.crt"), token: "<jwt>" });
```

```rust
// Rust
let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?.with_token("<jwt>");
// TLS + JWT
let client = AsyncFdbGatewayClient::connect_tls("https://localhost:50051", ca_pem).await?.with_token("<jwt>");
```

### Tenant RBAC

When JWT auth is enabled, you can restrict a token to a subset of tenants by including a `tenants` claim in the payload.

| `tenants` claim | Root keyspace | Named tenant `"alice"` |
|---|---|---|
| Absent (omitted) | ✅ | ✅ — backward compat; no restriction |
| `["alice"]` | ❌ | ✅ |
| `["", "alice"]` | ✅ — `""` = root | ✅ |
| `[]` | ❌ | ❌ — no access at all |

The tenant check runs at `BeginTransaction`, `ExecutePipeline`, and `Watch`. All subsequent data-plane RPCs (`Get`, `Set`, `Commit`, `Rollback`, `GetRange`, …) additionally enforce **transaction ownership**: a request is rejected unless its JWT `sub` matches the `sub` of the token that opened the transaction. This prevents one authenticated principal from reading, writing, or committing another principal's in-flight transaction. Violations return gRPC status `PERMISSION_DENIED`.

**Example token payloads:**

```json
// Unrestricted admin token (no tenants claim)
{ "sub": "admin", "exp": 9999999999 }

// Token scoped to a single tenant
{ "sub": "alice-service", "exp": 9999999999, "tenants": ["alice"] }

// Token allowed to use root keyspace + one named tenant
{ "sub": "legacy", "exp": 9999999999, "tenants": ["", "alice"] }
```

Generate a scoped dev token:

```bash
JWT_SECRET=mysecret python scripts/gen-dev-token.py --sub alice-service \
  --extra '{"tenants": ["alice"]}'
```

### gRPC-Web

The gateway speaks native gRPC (HTTP/2 + binary protobuf) **and** [gRPC-Web](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-WEB.md) on the same port (`LISTEN_ADDR`). gRPC-Web is the binary-framed variant that works over HTTP/1.1 and through HTTP proxies that don't support HTTP/2.

Browser clients and environments that terminate HTTP/2 at a load balancer can connect without any proxy or translation layer.

All 15 RPCs are supported, including the three server-streaming ones (`GetRange`, `GetMappedRange`, `Watch`). JWT authentication, TLS, and mTLS all apply identically.

### HTTP+JSON transcoding

When `HTTP_ADDR` is set, the gateway starts a second listener that exposes every RPC as a plain JSON endpoint — no protobuf library needed. This is useful for quick scripting, CLI tools, and environments where gRPC tooling is unavailable.

**URL convention** — `POST /fdb_gateway.v1.FdbGateway/<MethodName>`

**Request**: `Content-Type: application/json`  
**Response**: JSON-encoded protobuf response (proto3 JSON mapping — bytes are base64url, enums are strings)  
**Errors**: JSON body `{"code": <int>, "message": "..."}` with an appropriate HTTP status code

**Streaming RPCs** (`GetRange`, `GetMappedRange`, `Watch`): add `Accept: text/event-stream` to receive responses as [Server-Sent Events](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events). Each page/event is a `data:` line with a JSON-encoded protobuf message.

#### Smoke test (no auth)

```bash
HTTP_ADDR=0.0.0.0:8080 cargo run &

# Ping
curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/Ping \
  -H "Content-Type: application/json" -d '{"sentAt": 0}' | jq .

# Transaction lifecycle
TXN=$(curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/BeginTransaction \
  -H "Content-Type: application/json" -d '{"tenantName": ""}' | jq -r .transactionId)

curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/Set \
  -H "Content-Type: application/json" \
  -d "{\"transactionId\": \"$TXN\", \"entries\": [{\"key\": {\"packed\": \"\"}, \"value\": \"aGVsbG8=\"}]}"

curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/Commit \
  -H "Content-Type: application/json" -d "{\"transactionId\": \"$TXN\"}" | jq .
```

#### With JWT

```bash
JWT_SECRET=mysecret HTTP_ADDR=0.0.0.0:8080 cargo run &
TOKEN=$(JWT_SECRET=mysecret python scripts/gen-dev-token.py)

curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/Ping \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"sentAt": 0}' | jq .
```

#### With TLS

```bash
TLS_CERT_FILE=certs/server.crt TLS_KEY_FILE=certs/server.key \
HTTP_ADDR=0.0.0.0:8443 cargo run &

curl --cacert certs/ca.crt -s -X POST \
  https://localhost:8443/fdb_gateway.v1.FdbGateway/Ping \
  -H "Content-Type: application/json" -d '{"sentAt": 0}' | jq .
```

#### Streaming with SSE

```bash
TXN=$(curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/BeginTransaction \
  -H "Content-Type: application/json" -d '{"tenantName": ""}' | jq -r .transactionId)

# GetRange — each SSE event is a GetRangePage JSON object
curl -s -N -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/GetRange \
  -H "Content-Type: application/json" \
  -H "Accept: text/event-stream" \
  -d "{\"transactionId\": \"$TXN\", \"low\": {\"packed\": \"\"}, \"high\": {\"packed\": \"/w==\"}}"
```

### Circuit breaker

The gateway includes a sliding-window circuit breaker that protects against FDB brownouts. When the FDB error rate exceeds a threshold the circuit trips to **open** and all FDB-touching RPCs return `UNAVAILABLE` immediately, preventing clients from queuing requests that would time out.

State machine:

```
Closed  ──(≥ CB_ERROR_THRESHOLD errors in CB_WINDOW_SECS)──►  Open
Open    ──(CB_OPEN_SECS elapsed)──────────────────────────►  HalfOpen
HalfOpen ──(FDB call succeeds)────────────────────────────►  Closed
HalfOpen ──(FDB call fails)───────────────────────────────►  Open
```

RPCs that do **not** touch FDB (`Ping`, `Rollback`, `Set`, `Delete`, `ClearRange`, `Mutate`, `SetReadVersion`) bypass the circuit breaker and always pass through.

Three Prometheus metrics track the breaker:

| Metric | Type | Description |
|--------|------|-------------|
| `fdb_gateway_circuit_breaker_state` | Gauge | 0 = closed, 1 = half-open, 2 = open |
| `fdb_gateway_circuit_breaker_rejections_total` | Counter | Requests rejected while open |
| `fdb_gateway_circuit_breaker_trips_total` | Counter | Times the circuit has tripped to open |

Tune the defaults via environment variables:

```bash
CB_ERROR_THRESHOLD=5 CB_WINDOW_SECS=10 CB_OPEN_SECS=30 cargo run
```

### Building natively (macOS)

Requires the FDB client library (`libfdb_c`). Install from the [FDB 7.3.29 release](https://github.com/apple/foundationdb/releases/tag/7.3.29).

```bash
RUSTFLAGS="-L /usr/local/lib" cargo build
```

### Pre-commit hooks

```bash
pip install pre-commit
pre-commit install      # installs hooks into .git/hooks/pre-commit
pre-commit run --all-files  # run manually against all files
```

Hooks: **ruff** (Python lint + autofix), **ruff-format** (Python format), **prettier** (TypeScript format), **eslint** (TypeScript lint), **rustfmt** (Rust format), **clippy** (Rust lint, `-D warnings`).

### Regenerating proto stubs

```bash
# Python
cd python-client && bash scripts/generate_proto.sh

# TypeScript
cd typescript-client && npm run generate
```

Stubs are committed (`python-client/fdb_gateway/proto/` and `typescript-client/src/generated/`) — only regenerate after changing `proto/fdb_gateway.proto`.

### Generating documentation

**Rust** (rustdoc):

```bash
cargo doc --open                        # open in browser
cargo doc --no-deps                     # skip dependency docs (faster)
```

Docs are written inline with TSDoc-style `///` comments and built into `target/doc/`.

**TypeScript** (TypeDoc):

```bash
cd typescript-client
npm run docs          # generate into typescript-client/docs/
npm run docs -- --watch  # watch mode
```

TypeDoc reads `tsconfig.json` and emits HTML to `typescript-client/docs/`. The `docs/` directory is gitignored.

**Python** (Sphinx + autodoc):

```bash
cd python-client
pip install -e ".[docs]"   # installs sphinx, furo, sphinx-autodoc-typehints
make -C docs html          # output: python-client/docs/_build/html/index.html
open docs/_build/html/index.html
```

Live-reload while editing docs (requires `sphinx-autobuild`):

```bash
pip install sphinx-autobuild
make -C docs livehtml      # serves on http://127.0.0.1:8000
```

The docs source lives in `python-client/docs/` (`conf.py`, `index.rst`, `api.rst`, `quickstart.rst`). The build output (`_build/`) is gitignored.

## fdbcli

Connect to the FDB cluster running inside the compose stack:

```bash
docker compose exec fdb fdbcli
```

Common commands inside `fdbcli`:

```
status                  # cluster health and configuration
status json             # full status as JSON
writemode on            # enable writes in fdbcli
set mykey myvalue       # write a key
get mykey               # read a key
getrange "" \xff        # scan all keys
clear mykey             # delete a key
exit
```

## CLI (`fdb-gateway-cli`)

`fdb-gateway-cli` is a single binary for interacting with the gateway from the shell or CI pipelines — no client library needed.

### Installation

```bash
cargo install --path cli
```

### Global flags

| Flag | Env var | Default | Description |
|------|---------|---------|-------------|
| `--addr` | `FDB_GATEWAY_ADDR` | `http://localhost:50051` | Gateway address |
| `--tls-ca` | `FDB_GATEWAY_CA` | _(unset)_ | Path to PEM CA; enables TLS |
| `--tls-cert` | `FDB_GATEWAY_CERT` | _(unset)_ | Client cert (mTLS) |
| `--tls-key` | `FDB_GATEWAY_KEY` | _(unset)_ | Client key (mTLS) |
| `--token` | `FDB_GATEWAY_TOKEN` | _(unset)_ | JWT bearer token |
| `--output` | | `text` | Output format: `text` or `json` |
| `--encoding` | | `hex` | Key/value encoding: `hex`, `utf8`, or `raw` |

### Commands

#### `status` — check gateway and FDB health

Exits 0 if the gateway is reachable and FDB is healthy, 1 otherwise. Useful as a liveness check in CI or `docker-compose` `depends_on` scripts.

```bash
fdb-gateway-cli status
# gateway  ok  fdb  ok  rtt=1.23ms

fdb-gateway-cli --output json status
# {"gateway":"ok","fdb":"ok","rtt_ms":1.23,"ok":true}
```

#### `ping` — measure round-trip latency

```bash
fdb-gateway-cli ping                   # one ping
fdb-gateway-cli ping --count 5         # 5 pings with stats summary
fdb-gateway-cli ping --duration 10s    # ping for 10 seconds
fdb-gateway-cli ping --interval 500ms  # custom inter-ping delay
```

#### `get` — fetch keys

```bash
fdb-gateway-cli get 6b657931 6b657932
# or with UTF-8 encoding:
fdb-gateway-cli --encoding utf8 get key1 key2
```

#### `set` — write key=value pairs

```bash
fdb-gateway-cli set 6b657931=76616c31 6b657932=76616c32
fdb-gateway-cli --encoding utf8 set key1=val1 key2=val2
```

#### `delete` — delete keys

```bash
fdb-gateway-cli delete 6b657931 6b657932
fdb-gateway-cli --encoding utf8 delete key1 key2
```

#### `get-range` / `scan` — range scan

`scan` is an alias for `get-range`.

```bash
fdb-gateway-cli get-range --low 6100 --high 6200
fdb-gateway-cli scan --low 6100 --high 6200 --limit 100 --reverse
fdb-gateway-cli --encoding utf8 scan --low a --high z
```

#### `pipeline` — multiple ops in one round-trip

```bash
fdb-gateway-cli pipeline \
  set 6b31=7631 6b32=7632 \
  get 6b31 6b32 \
  commit
```

### JSON output

All commands support `--output json` for machine-readable output; each line is a self-contained JSON object (newline-delimited JSON).

```bash
fdb-gateway-cli --output json get 6b657931
# {"key":"6b657931","value":"76616c31"}
```

## Gateway Explorer

`examples/explorer/` is a zero-dependency static HTML page that lets you call every fdb-gateway method interactively through the HTTP+JSON transcoding endpoint — no tooling or library needed.

**Start:**

```bash
docker compose up          # gateway HTTP+JSON is on localhost:8080
open examples/explorer/index.html  # or just double-click in Finder
```

The page connects to `http://localhost:8080` by default. Features:

- **Operation dropdown** grouped by category (lifecycle, reads, writes, streaming, admin)
- **Dynamic field rendering** per operation — only relevant fields are shown
- **JSON syntax-highlighted responses** with collapsible sections
- **SSE streaming display** for `GetRange`, `GetMappedRange`, and `Watch` — events appear in real time
- **Base64 decode hints** for byte fields
- **JWT token config** — paste a token once and it's attached to all subsequent requests
- **Copy-to-clipboard** for responses

The gateway adds CORS headers (`Access-Control-Allow-Origin: *`) on the HTTP+JSON listener, so the page works when opened from a `file://` URL or from a different port.

## Claude command: `/fdb-status`

The project ships a custom Claude Code slash command that fetches the live cluster status JSON and produces a structured health report directly in your conversation.

**Usage** — in any Claude Code session with this repo as the working directory:

```
/fdb-status
```

**What it does:**

1. Runs `docker compose exec fdb fdbcli --exec "status json"` to fetch the live cluster status.
2. Evaluates seven signal areas in priority order: reachability, fault tolerance, data health, latency, transaction conflict rate, QoS / ratekeeper throttling, and per-process health (CPU, disk, memory, data lag).
3. Assigns each triggered condition a severity: **CRITICAL**, **WARNING**, or **INFO**.
4. Determines an overall status: **HEALTHY**, **DEGRADED**, or **CRITICAL**.
5. Maps every issue to a concrete remediation step.

**Example output:**

```
## FDB Cluster Health Report

**Status:** HEALTHY

### Issues
None

### Remediation
None required

### Key Metrics
| Metric                        | Value                              |
|-------------------------------|------------------------------------|
| Database available            | true                               |
| Database healthy              | true                               |
| Fault tolerance (availability)| 0 zone failures                    |
| Fault tolerance (data)        | 0 zone failures                    |
| Commit latency                | 1.23 ms                            |
| Read latency                  | 0.45 ms                            |
| Transaction start latency     | 0.12 ms                            |
| Transaction rate              | 42/s started, 40/s committed, 0/s conflicted |
| Conflict rate                 | 0.0%                               |
| Data state                    | healthy                            |
| Data moving                   | 0.0 MB in flight                   |
| Degraded processes            | 0                                  |
| Processes                     | 1 total                            |
| TPS limit (ratekeeper)        | 1000000                            |
| Performance limited by        | workload                           |
| Min storage free space        | 45.2 GB                            |
| Min log free space            | 45.2 GB                            |
```

The command definition lives in `.claude/commands/fdb-status.md`. It requires the compose stack to be running (`docker compose up`). See `docs/fdb-status-json.md` for the full schema of the FDB status JSON document.

## Benchmarks

Two benchmark binaries are in the `bench/` crate. Build with `cargo build -p fdb-gateway-bench --release` or run directly with `cargo run`.

**Write benchmark** — concurrent workers, each writing batches of UUID keys with random values:

```bash
cargo run -p fdb-gateway-bench --release --bin fdb-gateway-bench-write -- \
  --workers 20 --duration 30 --batch-size 10 --value-size 1024

# Options:
#   --address   http://localhost:50051  Gateway gRPC address (env: FDB_GATEWAY_ADDR)
#   --workers   10                      Concurrent worker tasks
#   --duration  30.0                    Seconds to run
#   --batch-size 10                     Key-value pairs per transaction
#   --value-size 1024                   Value size in bytes
```

**Ping benchmark** — concurrent workers sending Ping RPCs as fast as possible:

```bash
cargo run -p fdb-gateway-bench --release --bin fdb-gateway-bench-ping -- \
  --workers 20 --duration 30

# Options:
#   --address   http://localhost:50051  Gateway gRPC address (env: FDB_GATEWAY_ADDR)
#   --workers   10                      Concurrent worker tasks
#   --duration  30.0                    Seconds to run
```

Both benchmarks report throughput and a latency summary table (mean, p50, p95, p99, max).

## Concurrency and throughput

### Threading model

`#[tokio::main]` uses the default multi-thread scheduler: **one worker thread per logical CPU**. This can be overridden at runtime without code changes:

```bash
TOKIO_WORKER_THREADS=16 fdb-gateway
```

Because almost all work is I/O-bound (waiting on FDB), the default is usually sufficient. The real ceiling is the FDB network thread (see below).

### Bottlenecks

| Layer | Behaviour | How to address |
|---|---|---|
| **FDB network thread** | The FDB C library runs a **single** background thread per process regardless of Tokio thread count. All `get`, `set`, `commit` calls funnel through it. This is the dominant bottleneck under heavy write load. | Run multiple gateway instances behind a load balancer — each process gets its own FDB network thread. |
| **HTTP/2 flow-control windows** | tonic defaults to 65,535-byte initial window sizes. Under many concurrent small RPCs these windows stay open, but bulk workloads can stall. | Raise `initial_stream_window_size` / `initial_connection_window_size` on `Server::builder()` (e.g. 4 MB / 16 MB). |
| **Pipeline vs stateful API** | Each stateful RPC (`Begin`, `Get`, `Set`, `Commit`) is a separate round-trip. | Use `ExecutePipeline` to collapse a full transaction into one RPC — the single highest-impact change available without server modification. |
| **Active transaction map** | `DashMap` grows unbounded if clients crash without committing. | Add a TTL reaper or cap entries with a `Semaphore`. |
| **Request concurrency limit** | No limit is enforced — all incoming RPCs are dispatched immediately. | Add `tower::limit::ConcurrencyLimitLayer` to `Server::builder()` if explicit backpressure is needed. |

### Tuning the HTTP/2 windows

In `src/main.rs`, replace the bare `Server::builder()` with:

```rust
tonic::transport::Server::builder()
    .initial_stream_window_size(4 * 1024 * 1024)       // 4 MB per stream
    .initial_connection_window_size(16 * 1024 * 1024)   // 16 MB per connection
    .add_service(...)
```

### Scaling out

Because each gateway process owns one FDB network thread, the simplest way to multiply throughput is to run several gateway instances and load-balance gRPC connections across them. All state (FDB transactions) lives on the server that opened it — clients must send follow-up RPCs to the same instance for the lifetime of a transaction. Stateless pipeline RPCs (`ExecutePipeline`) can be freely spread across instances.

## Testing

**Rust integration tests** — run inside Docker (FDB advertises its internal Docker IP, which is not reachable from the macOS host):

```bash
# Build the test image (first time or after source changes)
docker compose build rust-test

# Run all integration tests
docker compose --profile test run --rm rust-test

# Run a single test
docker compose --profile test run --rm rust-test cargo test --test integration_test test_set_get_roundtrip
```

**Python e2e tests** — testcontainers spins up the full stack automatically:

```bash
cd python-client
pip install -e ".[test]"
pytest tests/ -v
```

**TypeScript e2e tests** — testcontainers spins up the full stack automatically:

```bash
cd typescript-client
npm install
npm test
```

Both Python and TypeScript test suites require `docker compose build` before the first run.

## Operations

### Health checks

The gateway exposes two HTTP health endpoints on `METRICS_ADDR` (default `0.0.0.0:9090`), the same address that serves Prometheus metrics:

| Path | Purpose |
|---|---|
| `/healthz/live` | Liveness — returns `200 OK` immediately while the process is running. |
| `/healthz/ready` | Readiness — attempts `GetReadVersion` against FDB; returns `200 OK` when reachable, `503` otherwise. |

```bash
curl -sf http://localhost:9090/healthz/live && echo ok
curl -sf http://localhost:9090/healthz/ready && echo ok
```

Kubernetes probe configuration:

```yaml
livenessProbe:
  httpGet:
    path: /healthz/live
    port: 9090
readinessProbe:
  httpGet:
    path: /healthz/ready
    port: 9090
  failureThreshold: 3
  periodSeconds: 10
```

### Graceful shutdown

The gateway handles `SIGTERM` and `SIGINT` with a two-phase shutdown:

1. **Stop accepting new RPCs** — the gRPC server stops accepting new connections immediately.
2. **Drain in-flight RPCs** — waits for all executing handlers to complete.
3. **Roll back open transactions** — any server-side FDB transaction still open is dropped (FDB C client aborts it automatically).
4. **Flush OTel spans** — the OTLP batch exporter flushes buffered spans before exit.

The metrics/health HTTP server shuts down after the gRPC drain completes. A `docker stop` or Kubernetes rolling restart will not silently discard committed work.

### Distributed tracing (OpenTelemetry)

The gateway propagates W3C `traceparent` headers through gRPC metadata and exports spans via OTLP gRPC. Tracing is optional — if the OTLP endpoint is unreachable at startup, the gateway logs a warning and continues without distributed tracing.

**Jaeger runs by default** with every `docker compose up`. Open the Jaeger UI at `http://localhost:16686` to explore traces — no extra flags needed.

```bash
docker compose up
# Jaeger UI: http://localhost:16686
# Grafana (with Jaeger datasource pre-wired): http://localhost:3000
```

To disable tracing entirely, set `OTEL_SDK_DISABLED=true` in the gateway service environment.

For a custom collector, override the endpoint:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://my-collector:4317
OTEL_SERVICE_NAME=fdb-gateway
```

### Compression

The gateway accepts and sends compressed gRPC messages using gzip and zstd. Compression is negotiated automatically at the HTTP/2 layer — no configuration required.

**How it works:**

- The server accepts compressed requests from any client that sends them (gzip or zstd).
- The server compresses responses when the client advertises it can accept compression via the `grpc-accept-encoding` request header.
- The Rust client sends requests compressed with gzip and accepts both gzip and zstd responses.
- The Python and TypeScript clients request gzip compression channel-wide.

Compression is most effective for large values (multi-KB blobs, serialised protobuf, JSON payloads). For small keys and values the overhead may outweigh the savings.

### Prometheus metrics

All metrics are served at `http://<METRICS_ADDR>/metrics` (default `http://localhost:9090/metrics`).

| Metric | Type | Labels | Description |
|---|---|---|---|
| `fdb_gateway_rpc_duration_seconds` | Histogram | `method`, `status` | gRPC handler latency. Buckets: 0.1ms–1s. |
| `fdb_gateway_active_transactions` | Gauge | — | Server-side transactions currently open. |
| `fdb_gateway_fdb_errors_total` | Counter | `method` | FoundationDB errors by RPC method. |
| `fdb_gateway_keys_read_total` | Counter | — | Keys fetched via `Get`. |
| `fdb_gateway_keys_written_total` | Counter | — | Key-value pairs written via `Set`. |
| `fdb_gateway_keys_deleted_total` | Counter | — | Keys deleted via `Delete`. |
| `fdb_gateway_range_pages_total` | Counter | — | Stream pages sent by `GetRange`. |
| `fdb_gateway_range_results_total` | Counter | — | Key-value pairs yielded by `GetRange`. |
| `fdb_gateway_key_writes_total` | Counter | `bucket` | Writes by 2-byte key-prefix bucket (hex). Used for heatmap dashboards. |
| `fdb_gateway_transactions_reaped_total` | Counter | — | Transactions expired by the TTL reaper (idle > 5.5 s). |
| `fdb_gateway_watches_fired_total` | Counter | — | Key-change events delivered to `Watch` stream clients. |
| `fdb_gateway_circuit_breaker_state` | Gauge | — | Circuit breaker state: 0 = closed, 1 = half-open, 2 = open. |
| `fdb_gateway_circuit_breaker_rejections_total` | Counter | — | Requests rejected while the circuit is open. |
| `fdb_gateway_circuit_breaker_trips_total` | Counter | — | Times the circuit has tripped to open. |

## Roadmap

### Transactions & API
- [x] **Watch keys** — streaming RPC that resolves when a watched key changes, eliminating polling
- [x] **Atomic mutations** — 12 named ops (`add`, `bit_and/or/xor`, `compare_and_clear`, `set_versionstamped_key/value`, etc.) via a `Mutate` RPC and pipeline command
- [x] **Snapshot reads** — optional flag on `Get`/`GetRange` to skip conflict tracking for read-heavy workloads
- [x] **Mapped-range scans** — `GetMappedRange` RPC exposes FDB 7.1+ `fdb_transaction_get_mapped_range` for server-side secondary-index lookups in one round-trip
- [x] **Tenant support** — FDB 7.1+ tenant field on `BeginTransaction` to partition the keyspace per tenant
- [x] **Versionstamp read** — `commit()` returns the 10-byte committed versionstamp (8-byte version + 2-byte batch order); `None`/`null` for read-only transactions; enables building monotonic event cursors
- [x] **Read-version pinning** — `SetReadVersion` / `GetReadVersion` RPCs to share a consistent snapshot across multiple gateway transactions
- [x] **Transaction options** — pass FDB transaction option flags (`causal_read_risky`, `read_your_writes_disable`, `priority_batch`, `timeout_ms`, `tags`, and 13 others) via `BeginTransaction` for fine-grained latency / consistency trade-offs; supported on all three clients
- [ ] **Key selectors** — expose FDB key selectors (`last_less_than`, `first_greater_or_equal`, etc.) on `GetRange` for precise range boundary control without application-side key arithmetic
- [ ] **Conflict range inspection** — `GetReadConflictRange` / `GetWriteConflictRange` RPCs so clients can introspect which keys a transaction has tracked; useful for debugging retry storms
- [ ] **Estimated range size** — `GetEstimatedRangeSizeBytes` RPC to estimate storage footprint for a key range, enabling application-level sharding and split decisions
- [ ] **Cursor-based pagination** — stateless page-token alternative to streaming `GetRange` for clients that need resumable, non-streaming pagination

### Observability
- [x] **Distributed tracing** — propagate W3C `traceparent` through gRPC metadata; emit OpenTelemetry spans; Jaeger starts by default with `docker compose up`
- [x] **Per-transaction metrics** — read/write counts, conflict retries, and commit latency returned by `commit()`
- [x] **Structured access logs** — log each RPC with transaction ID, key count, latency, and outcome
- [ ] **Per-key-range access counters** — track read and write frequency per configurable key prefix bucket; expose as Prometheus metrics for identifying access hotspots before they saturate a shard
- [ ] **Hot shard detection** — detect storage shards with disproportionate read or write traffic by correlating gateway access counters with `fdb-status-exporter` per-process `query_queue_max` and `run_loop_busy` metrics; emit a warning log and a `fdb_gateway_hot_shard_detected` Prometheus gauge when a shard exceeds configurable thresholds
- [ ] **Hot shard remediation hints** — when a hot shard is detected, emit structured log events with the offending key prefix and a suggested mitigation strategy (key scatter via hash prefix, workload-based split hint for FDB operators, or read fan-out via replica reads)
- [ ] **Key access heatmap endpoint** — `GET /metrics/hotkeys` HTTP endpoint that returns the top-N most-accessed key prefixes (reads and writes separately) over a rolling 60-second window; useful for diagnosing hot spots without a full distributed tracing setup
- [ ] **OpenTelemetry metrics export** — emit gateway metrics via OTLP in addition to Prometheus, enabling native Grafana Alloy / OpenTelemetry Collector pipelines without a Prometheus scrape config
- [ ] **Trace sampling configuration** — environment variables (`OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG`) to configure head-based sampling rate; default to always-on in dev and ratio-based in production

### Reliability & Operations
- [x] **Transaction TTL reaper** — background task to expire and roll back transactions idle for more than 5.5 seconds, bounding `DashMap` memory growth
- [x] **Graceful shutdown** — drain in-flight RPCs and roll back open transactions before process exit
- [x] **Circuit breaker** — trip to an open state when FDB error rates exceed a threshold; return `UNAVAILABLE` immediately rather than queuing RPCs that will time out, preventing cascade overload during FDB brownouts
- [ ] **Rate limiting** — per-client / per-JWT-subject token-bucket rate limiting via Tower middleware
- [ ] **Write-path health check** — extend `/healthz/ready` to verify the write path, not just read version
- [ ] **Adaptive back-pressure** — monitor `cluster.qos.worst_queue_bytes_storage_server` via the status exporter and automatically apply per-client write throttling at the gateway before FDB's ratekeeper is forced to reject transactions
- [ ] **Configurable transaction TTL** — make the 5.5-second idle transaction timeout configurable via `TRANSACTION_TTL_SECS`; allow per-tenant overrides for workloads with legitimately long read phases
- [ ] **Soft concurrency limit** — configurable max in-flight RPCs (`MAX_CONCURRENT_RPCS`) before the gateway returns `RESOURCE_EXHAUSTED`, providing explicit backpressure without relying on OS-level TCP queuing

### Security
- [x] **mTLS** — mutual TLS so clients present certificates validated against a CA
- [x] **RBAC** — `tenants` JWT claim maps tokens to allowed FDB tenants; enforced at `BeginTransaction`, `ExecutePipeline`, and `Watch`
- [x] **Transaction ownership** — data-plane RPCs (`Get`, `Set`, `Commit`, `Rollback`, etc.) enforce that the caller's JWT `sub` matches the principal that opened the transaction, preventing cross-principal transaction hijacking
- [x] **JWT audience/issuer validation** — optional `JWT_AUDIENCE` and `JWT_ISSUER` env vars reject tokens minted for other services sharing the same secret
- [ ] **RS256 / JWKS endpoint** — accept RS256-signed JWTs and validate public keys against a configurable `JWKS_URL`, enabling plug-in integration with Auth0, Keycloak, and other OAuth2/OIDC providers without sharing a symmetric secret
- [ ] **Value encryption** — transparent AES-256-GCM encryption of values at the gateway layer; keys never hit FDB in plaintext
- [ ] **Audit log** — append-only log of every write and delete with timestamp, JWT subject, key, and operation; supports compliance requirements without FDB-level auditing
- [ ] **IP allowlist** — optional `ALLOWED_CIDR` environment variable to restrict client connections to a configurable address range at the gateway layer

### Developer Experience
- [x] **gRPC-Web / HTTP+JSON transcoding** — gRPC-Web on the existing port; HTTP+JSON on configurable `HTTP_ADDR` with SSE for streaming, JWT, TLS, and mTLS; enabled by default on port 8080 in the Compose stack
- [x] **Gateway Explorer UI** — zero-dependency static HTML page (`examples/explorer/`) to call every method interactively via the HTTP+JSON endpoint; CORS headers allow opening from `file://`
- [x] **Compression** — gRPC message compression (`gzip`/`zstd`) for large-value workloads via tonic `CompressionEncoding`
- [x] **CLI tool** — a `fdb-gateway-cli` binary wrapping common operations (get, set, scan, delete, ping, status) for use in scripts and CI without writing code
- [ ] **Additional language SDKs** — Go, Java, Ruby clients following the existing pattern
- [ ] **Schema registry** — optional key-to-protobuf-schema mapping stored in a reserved FDB keyspace; gateway validates and decodes values on read for debugging and introspection
- [ ] **OpenAPI / Swagger spec** — auto-generate an OpenAPI 3.1 spec from the proto definitions for the HTTP+JSON endpoint, enabling client generation, interactive docs, and `curl` snippet export
- [ ] **Explorer persistence** — save/load Explorer session state (server address, JWT, last operation, recent responses) to/from `localStorage` so settings survive page reloads
- [ ] **grpcurl / grpc-client-cli integration guide** — document common grpcurl one-liners for every RPC with reflection enabled, so operators can inspect the live gateway without installing the CLI tool

## Requirements

- Rust 1.82+ (uses `edition = "2021"`, requires `getrandom` v0.4 which needs Rust 1.82+)
- FoundationDB 7.3.29
- Docker + Docker Compose
- Python 3.10+ (Python client)
- Node.js 18+ (TypeScript client)

## Infrastructure

The `infra/` directory contains a Terraform module that provisions the full fdb-gateway stack on AWS EKS: VPC, EKS cluster (r7i.2xlarge nodes), ECR repositories, FoundationDB via the Kubernetes operator, and Prometheus + Grafana via kube-prometheus-stack.

### Prerequisites

- [Terraform](https://developer.hashicorp.com/terraform/install) >= 1.9
- [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) configured with credentials (`aws configure` or environment variables)
- [kubectl](https://kubernetes.io/docs/tasks/tools/)
- [Docker](https://docs.docker.com/get-docker/) (for building and pushing images)

### Phase 1 — Create ECR repositories

ECR repositories must exist before you can push images. Apply only the ECR resources first, using placeholder image values (not consumed in this phase):

```bash
cd infra
terraform init
terraform apply \
  -target=aws_ecr_repository.gateway \
  -target=aws_ecr_repository.status_exporter \
  -var="gateway_image=placeholder" \
  -var="status_exporter_image=placeholder" \
  -var="grafana_admin_password=placeholder"
```

Capture the repository URLs:

```bash
export ECR_GATEWAY=$(terraform output -raw ecr_gateway_url)
export ECR_STATUS=$(terraform output -raw ecr_status_exporter_url)
export AWS_REGION=$(terraform output -raw aws_region)
```

### Phase 2 — Build and push images

```bash
cd ..   # back to repo root

# Authenticate Docker to ECR
aws ecr get-login-password --region $AWS_REGION \
  | docker login --username AWS --password-stdin \
    "$(echo $ECR_GATEWAY | cut -d/ -f1)"

# Build and push fdb-gateway
docker build -f docker/gateway/Dockerfile -t "$ECR_GATEWAY:latest" .
docker push "$ECR_GATEWAY:latest"

# Build and push fdb-status-exporter
docker build -f docker/status-exporter/Dockerfile -t "$ECR_STATUS:latest" .
docker push "$ECR_STATUS:latest"
```

### Phase 3 — Full apply

```bash
cd infra
terraform apply \
  -var="gateway_image=${ECR_GATEWAY}:latest" \
  -var="status_exporter_image=${ECR_STATUS}:latest" \
  -var="grafana_admin_password=<your-secure-password>"
```

Optional variables:

| Variable | Default | Purpose |
|---|---|---|
| `aws_region` | `us-east-1` | AWS region |
| `cluster_name` | `fdb-gateway` | EKS cluster name and resource prefix |
| `node_instance_type` | `r7i.2xlarge` | EC2 instance type |
| `node_desired_size` | `3` | Node count |
| `jwt_secret` | _(empty)_ | Enable JWT auth on the gateway |
| `fdb_storage_size` | `100Gi` | PVC size per FDB storage process |

**FDB async note**: The FDB operator reconciles asynchronously. If the gateway pods start in `CrashLoopBackOff` because the cluster file ConfigMap isn't ready yet, wait for the cluster to become available and restart:

```bash
kubectl get foundationdbcluster -n fdb fdb-cluster -w
# Wait until the cluster shows Ready, then:
kubectl rollout restart deployment/fdb-gateway -n fdb
kubectl rollout restart deployment/fdb-status-exporter -n fdb
```

### Configure kubectl

```bash
# From the Terraform output:
$(cd infra && terraform output -raw configure_kubectl)

# Or manually:
aws eks update-kubeconfig \
  --region "$(cd infra && terraform output -raw aws_region)" \
  --name "$(cd infra && terraform output -raw cluster_name)"
```

### Access Grafana

Get the LoadBalancer URL (provisioned by AWS NLB, may take a few minutes):

```bash
cd infra && terraform output grafana_url
```

Open the URL in a browser:
- **Username**: `admin`
- **Password**: the value passed to `grafana_admin_password`

Pre-loaded dashboards are in the **FDB** folder:
- **FDB Overview** — FoundationDB cluster health, process status, storage metrics, and latency
- **FDB Gateway** — gRPC server metrics, per-method latency, transaction rates, and active connections

To access Grafana without the LoadBalancer (port-forward):

```bash
kubectl port-forward -n monitoring svc/kube-prometheus-stack-grafana 3000:80
# Open http://localhost:3000
```

### Useful kubectl commands

```bash
# Cluster nodes
kubectl get nodes

# All resources in the fdb namespace
kubectl get all -n fdb

# FDB cluster status (wait for Available)
kubectl get foundationdbcluster -n fdb

# FDB cluster detail
kubectl describe foundationdbcluster -n fdb fdb-cluster

# Tail gateway logs
kubectl logs -n fdb -l app=fdb-gateway -f

# Tail status-exporter logs
kubectl logs -n fdb -l app=fdb-status-exporter -f

# Port-forward gRPC endpoint locally
kubectl port-forward -n fdb svc/fdb-gateway 50051:50051

# Check Prometheus scrape targets
kubectl port-forward -n monitoring svc/kube-prometheus-stack-prometheus 9090:9090
# Open http://localhost:9090/targets

# Connect to fdbcli via an operator sidecar
kubectl exec -n fdb -it \
  "$(kubectl get pod -n fdb -l foundationdb.org/fdb-process-class=storage \
     -o jsonpath='{.items[0].metadata.name}')" \
  -c foundationdb-kubernetes-sidecar -- fdbcli
```
