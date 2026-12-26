# fdb-gateway Rust client

Async (`AsyncFdbGatewayClient`) and sync Rust client for [fdb-gateway](../README.md).

## Usage

Add to `Cargo.toml`:

```toml
[dependencies]
fdb-gateway-client = { path = "path/to/fdb-gateway/client" }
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
