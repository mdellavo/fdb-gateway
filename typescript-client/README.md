# fdb-gateway TypeScript client

Node.js client for [fdb-gateway](../README.md). Wraps the gRPC API in `FdbGatewayClient` / `Transaction` with FDB tuple-encoded keys.

## Usage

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
  [Key.pack("users", 42, "age"), new Value("30")],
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
  [Key.pack(42, "name"), new Value("Alice")], // stored as ("users", 42, "name")
  [Key.pack(42, "age"), new Value("30")], // stored as ("users", 42, "age")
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
  .set([
    [Key.pack("k1"), new Value("v1")],
    [Key.pack("k2"), new Value("v2")],
  ])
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
const results = await client
  .pipeline()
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
const low = Key.pack("index", ns);
const high = Key.pack("index", ns + "\x00");

const tr = await client.begin();
for await (const mkv of tr.getMappedRange(low, high, mapper)) {
  const [, , id] = mkv.key.unpack(); // index key: ("index", ns, id)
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
  new Promise((_, reject) => setTimeout(() => reject(new Error("timeout")), 30_000)),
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
class EventId {
  constructor(
    readonly id: bigint,
    readonly ts: Date,
  ) {}
}
const ev = new EventId(42n, new Date("2024-01-15"));

const key = Key.encode(["events", ev], (item) => {
  const e = item as EventId;
  return `${e.id}:${e.ts.toISOString()}`;
});
// stored as Key.pack("events", "42:2024-01-15T00:00:00.000Z")
```
