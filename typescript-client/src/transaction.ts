import type { ClientReadableStream } from "@grpc/grpc-js";
import type {
  CommitResponse,
  FdbGatewayClient as ProtoClient,
  GetMappedRangePage,
  GetRangePage,
} from "./generated/fdb_gateway";
import {
  ClearRangeRequest,
  CommitRequest,
  DeleteRequest,
  GetMappedRangeRequest,
  GetRangeRequest,
  GetReadVersionRequest,
  GetRequest,
  Key as ProtoKey,
  KeyValue,
  MutateRequest,
  MutationType as ProtoMutationType,
  RollbackRequest,
  SetReadVersionRequest,
  SetRequest,
} from "./generated/fdb_gateway";
import { Key, Value, strinc } from "./types";
import type { MappedKeyValue, TransactionMetrics } from "./types";

/**
 * A handle to a server-side FDB transaction.
 *
 * Obtain via {@link FdbGatewayClient.begin}. The gateway holds the underlying
 * FDB transaction; this object carries only the UUID used to reference it.
 *
 * Always end a transaction with {@link commit} or {@link rollback}. Using any
 * data method after the transaction has ended rejects with an error.
 *
 * For automatic conflict retry, prefer {@link FdbGatewayClient.transactional}.
 *
 * ## Keyspace prefixes
 *
 * Pass `{ prefix }` to {@link FdbGatewayClient.begin} to scope all key
 * operations to a namespace. Keys are sent to the server with the prefix
 * prepended, and the prefix is stripped from every key returned — so
 * application code works with prefix-relative keys throughout.
 *
 * ## Per-transaction metrics
 *
 * {@link commit} returns a {@link TransactionMetrics} object with read/write
 * counts and commit latency. When using {@link FdbGatewayClient.transactional},
 * the `conflictRetries` field reflects the number of retries before success.
 *
 * @example
 * ```ts
 * // Plain read-write transaction
 * const tr = await client.begin();
 * const [existing] = await tr.get([Key.pack("counter")]);
 * const n = existing ? existing.bytes.readUInt32BE() : 0;
 * await tr.set([[Key.pack("counter"), new Value(Buffer.from([n + 1]))]]);
 * const metrics = await tr.commit();
 * console.log(`written=${metrics.keysWritten} latency=${metrics.commitLatencyMs.toFixed(1)}ms`);
 * ```
 *
 * @example
 * ```ts
 * // Keyspace-scoped transaction
 * const tr = await client.begin({ prefix: Key.pack("users") });
 * await tr.set([[Key.pack(42, "name"), new Value("Alice")]]);
 * // stored as ("users", 42, "name")
 *
 * for await (const [key, val] of tr.getRange(Key.pack(42), Key.pack(43))) {
 *   console.log(key.unpack()); // [42, "name"], [42, "age"], ...
 * }
 * await tr.commit();
 * ```
 */
export class Transaction {
  private finished = false;

  // Per-transaction counters
  private keysRead = 0;
  private keysWritten = 0;
  private keysDeleted = 0;
  private rangeResults = 0;
  /** @internal injected by transactional() before passing to the user closure */
  conflictRetries = 0;

  /**
   * The server-assigned transaction ID (UUID).
   *
   * Exposed for logging and debugging; not needed for normal use.
   */
  readonly id: string;

  /** @internal */
  constructor(
    private readonly stub: ProtoClient,
    id: string,
    private readonly prefix?: Buffer,
  ) {
    this.id = id;
  }

  private prefixed(k: Key): Key {
    if (!this.prefix) return k;
    return new Key(Buffer.concat([this.prefix, k.packed]));
  }

  private check(): Error | null {
    if (this.finished) {
      return new Error("Transaction is already committed or rolled back");
    }
    return null;
  }

  // ── Data operations ──────────────────────────────────────────────────────

  /**
   * Fetch one or more keys in a single round-trip.
   *
   * @param keys - Keys to look up. May be empty (returns `[]`).
   * @returns A `Promise` resolving to an array aligned with `keys`. Each
   *   element is the corresponding `Value`, or `null` if the key does not exist.
   * @throws If the transaction has already been committed or rolled back.
   *
   * @example
   * ```ts
   * const [name, age] = await tr.get([Key.pack("user", "name"), Key.pack("user", "age")]);
   * if (name !== null) console.log(name.toString());
   * ```
   */
  get(keys: Key[], opts?: { snapshot?: boolean }): Promise<Array<Value | null>> {
    const err = this.check();
    if (err) return Promise.reject(err);
    this.keysRead += keys.length;
    return new Promise((resolve, reject) => {
      this.stub.get(
        GetRequest.create({
          transactionId: this.id,
          keys: keys.map((k) => ProtoKey.create({ packed: this.prefixed(k).packed })),
          snapshot: opts?.snapshot ?? false,
        }),
        (err, response) => {
          if (err) return reject(err);
          resolve(response.results.map((r) => (r.value !== undefined ? new Value(r.value) : null)));
        },
      );
    });
  }

  /**
   * Write one or more key-value pairs within this transaction.
   *
   * Writes are buffered on the server and applied atomically when the
   * transaction commits.
   *
   * @param entries - `[Key, Value]` pairs to write.
   * @throws If the transaction has already been committed or rolled back.
   */
  set(entries: Array<[Key, Value]>): Promise<void> {
    const err = this.check();
    if (err) return Promise.reject(err);
    this.keysWritten += entries.length;
    return new Promise((resolve, reject) => {
      this.stub.set(
        SetRequest.create({
          transactionId: this.id,
          entries: entries.map(([k, v]) =>
            KeyValue.create({
              key: ProtoKey.create({ packed: this.prefixed(k).packed }),
              value: v.bytes,
            }),
          ),
        }),
        (err) => {
          if (err) return reject(err);
          resolve();
        },
      );
    });
  }

  /**
   * Delete one or more keys within this transaction.
   *
   * Deleting a key that does not exist is a no-op.
   *
   * @param keys - Keys to remove.
   * @throws If the transaction has already been committed or rolled back.
   */
  delete(keys: Key[]): Promise<void> {
    const err = this.check();
    if (err) return Promise.reject(err);
    this.keysDeleted += keys.length;
    return new Promise((resolve, reject) => {
      this.stub.delete(
        DeleteRequest.create({
          transactionId: this.id,
          keys: keys.map((k) => ProtoKey.create({ packed: this.prefixed(k).packed })),
        }),
        (err) => {
          if (err) return reject(err);
          resolve();
        },
      );
    });
  }

  /**
   * Atomically delete all keys in the range `[low, high)`.
   *
   * A single FDB `clear_range` call — more efficient than fetching keys and
   * deleting them individually.
   *
   * @param low  - Inclusive lower bound.
   * @param high - Exclusive upper bound.
   * @throws If the transaction has already been committed or rolled back.
   */
  clearRange(low: Key, high: Key): Promise<void> {
    const err = this.check();
    if (err) return Promise.reject(err);
    return new Promise((resolve, reject) => {
      this.stub.clearRange(
        ClearRangeRequest.create({
          transactionId: this.id,
          low: ProtoKey.create({ packed: this.prefixed(low).packed }),
          high: ProtoKey.create({ packed: this.prefixed(high).packed }),
        }),
        (err) => {
          if (err) return reject(err);
          resolve();
        },
      );
    });
  }

  /**
   * Atomically delete all keys sharing `prefix` as a tuple prefix.
   *
   * Equivalent to `clearRange(prefix, strinc(prefix))` — covers every key
   * whose packed bytes start with `prefix.packed`.
   *
   * @throws If the transaction has already been committed or rolled back.
   */
  clearRangePrefix(prefix: Key): Promise<void> {
    const err = this.check();
    if (err) return Promise.reject(err);
    const lowBytes = this.prefixed(prefix).packed;
    const highBytes = strinc(lowBytes);
    return new Promise((resolve, reject) => {
      this.stub.clearRange(
        ClearRangeRequest.create({
          transactionId: this.id,
          low: ProtoKey.create({ packed: lowBytes }),
          high: ProtoKey.create({ packed: highBytes }),
        }),
        (err) => {
          if (err) return reject(err);
          resolve();
        },
      );
    });
  }

  // ── Atomic mutations ────────────────────────────────────────────────────────

  private mutateRaw(op: ProtoMutationType, key: Key, param: Buffer): Promise<void> {
    const err = this.check();
    if (err) return Promise.reject(err);
    return new Promise((resolve, reject) => {
      this.stub.mutate(
        MutateRequest.create({
          transactionId: this.id,
          mutationType: op,
          key: ProtoKey.create({ packed: this.prefixed(key).packed }),
          param,
        }),
        (err) => {
          if (err) return reject(err);
          resolve();
        },
      );
    });
  }

  /**
   * Atomically add `delta` to the 8-byte little-endian integer stored at `key`.
   *
   * If `key` does not exist it is treated as zero. Use a negative delta to
   * decrement.
   */
  add(key: Key, delta: bigint): Promise<void> {
    const buf = Buffer.alloc(8);
    buf.writeBigInt64LE(delta);
    return this.mutateRaw(ProtoMutationType.ADD, key, buf);
  }

  /** Atomically bitwise-AND the value at `key` with `mask`. */
  bitAnd(key: Key, mask: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.BIT_AND,
      key,
      mask instanceof Value ? mask.bytes : mask,
    );
  }

  /** Atomically bitwise-OR the value at `key` with `operand`. */
  bitOr(key: Key, operand: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.BIT_OR,
      key,
      operand instanceof Value ? operand.bytes : operand,
    );
  }

  /** Atomically bitwise-XOR the value at `key` with `operand`. */
  bitXor(key: Key, operand: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.BIT_XOR,
      key,
      operand instanceof Value ? operand.bytes : operand,
    );
  }

  /** Atomically append `suffix` to the value at `key` if the result fits. */
  appendIfFits(key: Key, suffix: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.APPEND_IF_FITS,
      key,
      suffix instanceof Value ? suffix.bytes : suffix,
    );
  }

  /** Atomically set `key` to the lexicographic max of its value and `candidate`. */
  atomicMax(key: Key, candidate: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.MAX,
      key,
      candidate instanceof Value ? candidate.bytes : candidate,
    );
  }

  /** Atomically set `key` to the lexicographic min of its value and `candidate`. */
  atomicMin(key: Key, candidate: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.MIN,
      key,
      candidate instanceof Value ? candidate.bytes : candidate,
    );
  }

  /** Atomically set `key` to the byte-wise max of its value and `candidate`. */
  byteMax(key: Key, candidate: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.BYTE_MAX,
      key,
      candidate instanceof Value ? candidate.bytes : candidate,
    );
  }

  /** Atomically set `key` to the byte-wise min of its value and `candidate`. */
  byteMin(key: Key, candidate: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.BYTE_MIN,
      key,
      candidate instanceof Value ? candidate.bytes : candidate,
    );
  }

  /**
   * Atomically clear `key` if its current value equals `expected`.
   *
   * If the values do not match, the key is left unchanged.
   */
  compareAndClear(key: Key, expected: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.COMPARE_AND_CLEAR,
      key,
      expected instanceof Value ? expected.bytes : expected,
    );
  }

  /**
   * Set `key` (which contains a 10-byte versionstamp placeholder) to `value`.
   *
   * The key must contain 10 zero bytes as a placeholder, followed by a 4-byte
   * little-endian integer indicating the offset of the placeholder within the
   * key. FDB fills in the actual versionstamp at commit time.
   */
  setVersionstampedKey(key: Key, value: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.SET_VERSIONSTAMPED_KEY,
      key,
      value instanceof Value ? value.bytes : value,
    );
  }

  /**
   * Set `key` to `value` (which contains a 10-byte versionstamp placeholder).
   *
   * The value must contain 10 zero bytes as a placeholder, followed by a 4-byte
   * little-endian integer indicating the offset.
   */
  setVersionstampedValue(key: Key, value: Buffer | Value): Promise<void> {
    return this.mutateRaw(
      ProtoMutationType.SET_VERSIONSTAMPED_VALUE,
      key,
      value instanceof Value ? value.bytes : value,
    );
  }

  /**
   * Stream key-value pairs in the range `[low, high)`.
   *
   * Returns an `AsyncIterable` that yields `[Key, Value]` pairs in order. The
   * server sends results in pages; pages are flattened transparently so callers
   * see a continuous stream.
   *
   * Range results are counted in {@link TransactionMetrics.rangeResults} as
   * items are consumed, so the iterable must be fully driven before `commit()`
   * to get an accurate count.
   *
   * @param low - Inclusive lower bound.
   * @param high - Exclusive upper bound. Use `Key.pack(prefix + "\x00")` to
   *   cover all keys under a prefix.
   * @param opts.limit - Maximum number of pairs to return (`0` = no limit).
   * @param opts.descending - When `true`, iterate from `high` toward `low`.
   * @param opts.pageSize - Server-side page size hint (`0` = server default).
   * @throws If the transaction has already been committed or rolled back.
   *
   * @example
   * ```ts
   * const low  = Key.pack("users");
   * const high = Key.pack("users\x00");
   *
   * for await (const [key, value] of tr.getRange(low, high)) {
   *   const [, id, field] = key.unpack();
   *   console.log(id, field, value.toString());
   * }
   * await tr.commit();
   * ```
   */
  getRange(
    low: Key,
    high: Key,
    opts: { limit?: number; descending?: boolean; pageSize?: number; snapshot?: boolean } = {},
  ): AsyncIterable<[Key, Value]> {
    const checkErr = this.check();
    if (checkErr) {
      const e = checkErr;
      return { [Symbol.asyncIterator]: () => ({ next: () => Promise.reject(e) }) };
    }
    const stub = this.stub;
    const id = this.id;
    const pfx = this.prefix;
    const fullKey = (k: Key): Key => (pfx ? new Key(Buffer.concat([pfx, k.packed])) : k);
    const stripKey = (k: Key): Key => (pfx ? new Key(k.packed.subarray(pfx.length)) : k);
    // Arrow function captures `this` (Transaction) lexically so the stream
    // data handler can update rangeResults without aliasing `this`.
    const addRangeResults = (n: number): void => {
      this.rangeResults += n;
    };

    return {
      [Symbol.asyncIterator](): AsyncIterator<[Key, Value]> {
        const stream: ClientReadableStream<GetRangePage> = stub.getRange(
          GetRangeRequest.create({
            transactionId: id,
            low: ProtoKey.create({ packed: fullKey(low).packed }),
            high: ProtoKey.create({ packed: fullKey(high).packed }),
            limit: opts.limit ?? 0,
            descending: opts.descending ?? false,
            pageSize: opts.pageSize ?? 0,
            snapshot: opts.snapshot ?? false,
          }),
        );

        const buffer: Array<[Key, Value]> = [];
        let done = false;
        let error: Error | null = null;
        let notify: (() => void) | null = null;

        const wake = (): void => {
          notify?.();
          notify = null;
        };

        stream.on("data", (page: GetRangePage) => {
          addRangeResults(page.results.length);
          for (const kv of page.results) {
            buffer.push([
              stripKey(new Key(kv.key?.packed ?? Buffer.alloc(0))),
              new Value(kv.value),
            ]);
          }
          wake();
        });
        stream.on("end", () => {
          done = true;
          wake();
        });
        stream.on("error", (err: Error) => {
          error = err;
          wake();
        });

        return {
          async next(): Promise<IteratorResult<[Key, Value]>> {
            for (;;) {
              if (buffer.length > 0) {
                return { value: buffer.shift()!, done: false };
              }
              if (error) throw error;
              if (done) return { value: undefined as never, done: true };
              await new Promise<void>((r) => {
                notify = r;
              });
            }
          },
        };
      },
    };
  }

  /**
   * Stream all key-value pairs whose packed bytes share `prefix` as a prefix.
   *
   * Equivalent to `getRange(prefix, strinc(prefix), opts)` — covers every key
   * whose tuple-encoded bytes begin with `prefix.packed`.
   *
   * @param prefix - The tuple prefix to scan under.
   * @param opts.limit      - Maximum pairs to return (`0` = no limit).
   * @param opts.descending - Iterate from high toward low when `true`.
   * @param opts.pageSize   - Server-side page size hint.
   * @param opts.snapshot   - Skip read-conflict tracking when `true`.
   * @throws If the transaction has already been committed or rolled back.
   */
  getRangePrefix(
    prefix: Key,
    opts: { limit?: number; descending?: boolean; pageSize?: number; snapshot?: boolean } = {},
  ): AsyncIterable<[Key, Value]> {
    const checkErr = this.check();
    if (checkErr) {
      const e = checkErr;
      return { [Symbol.asyncIterator]: () => ({ next: () => Promise.reject(e) }) };
    }
    const stub = this.stub;
    const id = this.id;
    const pfx = this.prefix;
    const fullKey = (k: Key): Key => (pfx ? new Key(Buffer.concat([pfx, k.packed])) : k);
    const stripKey = (k: Key): Key => (pfx ? new Key(k.packed.subarray(pfx.length)) : k);
    const addRangeResults = (n: number): void => {
      this.rangeResults += n;
    };

    const lowBytes = fullKey(prefix).packed;
    const highBytes = strinc(lowBytes);

    return {
      [Symbol.asyncIterator](): AsyncIterator<[Key, Value]> {
        const stream = stub.getRange(
          GetRangeRequest.create({
            transactionId: id,
            low: ProtoKey.create({ packed: lowBytes }),
            high: ProtoKey.create({ packed: highBytes }),
            limit: opts.limit ?? 0,
            descending: opts.descending ?? false,
            pageSize: opts.pageSize ?? 0,
            snapshot: opts.snapshot ?? false,
          }),
        );

        const buffer: Array<[Key, Value]> = [];
        let done = false;
        let error: Error | null = null;
        let notify: (() => void) | null = null;

        const wake = (): void => {
          notify?.();
          notify = null;
        };

        stream.on("data", (page) => {
          addRangeResults(page.results.length);
          for (const kv of page.results) {
            buffer.push([
              stripKey(new Key(kv.key?.packed ?? Buffer.alloc(0))),
              new Value(kv.value),
            ]);
          }
          wake();
        });
        stream.on("end", () => {
          done = true;
          wake();
        });
        stream.on("error", (err: Error) => {
          error = err;
          wake();
        });

        return {
          async next(): Promise<IteratorResult<[Key, Value]>> {
            for (;;) {
              if (buffer.length > 0) {
                return { value: buffer.shift()!, done: false };
              }
              if (error) throw error;
              if (done) return { value: undefined as never, done: true };
              await new Promise<void>((r) => {
                notify = r;
              });
            }
          },
        };
      },
    };
  }

  /**
   * Scan a primary range and, for each matched key, apply `mapper` to fetch a
   * secondary range — all in a single FDB server-side round-trip.
   *
   * The mapper is an opaque FDB-tuple-encoded `Buffer` using `{K[N]}` and
   * `{...}` placeholder syntax. Build it with the `tuple` module:
   * ```ts
   * import { packTuple } from "./tuple";
   * const mapper = Buffer.from(packTuple(["data", ns, "{K[2]}", "{...}"]));
   * ```
   *
   * @param low    - Start of the primary range (inclusive, prefix-relative).
   * @param high   - End of the primary range (exclusive, prefix-relative).
   * @param mapper - FDB-tuple-encoded mapper bytes.
   * @param opts   - Same options as {@link getRange}.
   */
  getMappedRange(
    low: Key,
    high: Key,
    mapper: Buffer,
    opts: { limit?: number; descending?: boolean; pageSize?: number; snapshot?: boolean } = {},
  ): AsyncIterable<MappedKeyValue> {
    const checkErr = this.check();
    if (checkErr) {
      const e = checkErr;
      return { [Symbol.asyncIterator]: () => ({ next: () => Promise.reject(e) }) };
    }
    const stub = this.stub;
    const id = this.id;
    const pfx = this.prefix;
    const fullKey = (k: Key): Key => (pfx ? new Key(Buffer.concat([pfx, k.packed])) : k);
    const stripKey = (k: Key): Key => (pfx ? new Key(k.packed.subarray(pfx.length)) : k);

    return {
      [Symbol.asyncIterator](): AsyncIterator<MappedKeyValue> {
        const stream: ClientReadableStream<GetMappedRangePage> = stub.getMappedRange(
          GetMappedRangeRequest.create({
            transactionId: id,
            low: ProtoKey.create({ packed: fullKey(low).packed }),
            high: ProtoKey.create({ packed: fullKey(high).packed }),
            mapper,
            limit: opts.limit ?? 0,
            descending: opts.descending ?? false,
            pageSize: opts.pageSize ?? 0,
            snapshot: opts.snapshot ?? false,
          }),
        );

        const buffer: MappedKeyValue[] = [];
        let done = false;
        let error: Error | null = null;
        let notify: (() => void) | null = null;

        const wake = (): void => {
          notify?.();
          notify = null;
        };

        stream.on("data", (page: GetMappedRangePage) => {
          for (const mkv of page.results) {
            buffer.push({
              key: stripKey(new Key(mkv.key?.packed ?? Buffer.alloc(0))),
              value: new Value(mkv.value),
              beginRange: stripKey(new Key(mkv.beginRange?.packed ?? Buffer.alloc(0))),
              endRange: stripKey(new Key(mkv.endRange?.packed ?? Buffer.alloc(0))),
              mapped: mkv.mapped.map((kv) => [
                stripKey(new Key(kv.key?.packed ?? Buffer.alloc(0))),
                new Value(kv.value),
              ]),
            });
          }
          wake();
        });
        stream.on("end", () => {
          done = true;
          wake();
        });
        stream.on("error", (err: Error) => {
          error = err;
          wake();
        });

        return {
          async next(): Promise<IteratorResult<MappedKeyValue>> {
            for (;;) {
              if (buffer.length > 0) {
                return { value: buffer.shift()!, done: false };
              }
              if (error) throw error;
              if (done) return { value: undefined as never, done: true };
              await new Promise<void>((r) => {
                notify = r;
              });
            }
          },
        };
      },
    };
  }

  // ── Read-version pinning ─────────────────────────────────────────────────

  /**
   * Return the read version for this transaction.
   *
   * Forces a GRV fetch from the FDB sequencer if the read version has not
   * yet been obtained. The returned version can be passed to
   * {@link setReadVersion} on another transaction to share a consistent
   * snapshot.
   */
  getReadVersion(): Promise<number> {
    const err = this.check();
    if (err) return Promise.reject(err);
    return new Promise((resolve, reject) => {
      this.stub.getReadVersion(
        GetReadVersionRequest.create({ transactionId: this.id }),
        (err, response) => {
          if (err) return reject(err);
          resolve(response.version);
        },
      );
    });
  }

  /**
   * Pin this transaction to a specific read version.
   *
   * Bypasses the FDB sequencer — the transaction sees the database exactly as
   * it was at `version`. Pass a version obtained from {@link getReadVersion}
   * on another transaction to share a consistent snapshot.
   */
  setReadVersion(version: number): Promise<void> {
    const err = this.check();
    if (err) return Promise.reject(err);
    return new Promise((resolve, reject) => {
      this.stub.setReadVersion(
        SetReadVersionRequest.create({ transactionId: this.id, version }),
        (err) => {
          if (err) return reject(err);
          resolve();
        },
      );
    });
  }

  // ── Lifecycle ────────────────────────────────────────────────────────────

  /**
   * Commit the transaction, making all writes permanent.
   *
   * Returns {@link TransactionMetrics} with per-transaction read/write counts
   * and commit latency. `conflictRetries` is non-zero only when this
   * transaction was obtained via {@link FdbGatewayClient.transactional}.
   *
   * After `commit()` resolves the transaction is finished; calling any method
   * on it will reject. If FDB detects a conflict with a concurrent transaction
   * the returned promise rejects with a gRPC `ABORTED` error — use
   * {@link FdbGatewayClient.transactional} to retry automatically.
   */
  commit(): Promise<TransactionMetrics> {
    const err = this.check();
    if (err) return Promise.reject(err);
    this.finished = true;
    const sentAt = Date.now();
    const snap = {
      keysRead: this.keysRead,
      keysWritten: this.keysWritten,
      keysDeleted: this.keysDeleted,
      rangeResults: this.rangeResults,
      conflictRetries: this.conflictRetries,
    };
    return new Promise((resolve, reject) => {
      this.stub.commit(
        CommitRequest.create({ transactionId: this.id }),
        (err, response: CommitResponse) => {
          if (err) return reject(err);
          const vs = response.versionstamp;
          const versionstamp = vs && vs.length > 0 ? Buffer.from(vs) : null;
          resolve({ ...snap, commitLatencyMs: Date.now() - sentAt, versionstamp });
        },
      );
    });
  }

  /**
   * Roll back the transaction, discarding all pending writes.
   *
   * Safe to call on an already-finished transaction — resolves immediately
   * without making a network call. Useful in `finally` blocks or error
   * handlers where you're unsure whether `commit()` was called.
   */
  rollback(): Promise<void> {
    if (this.finished) return Promise.resolve();
    this.finished = true;
    return new Promise((resolve, reject) => {
      this.stub.rollback(RollbackRequest.create({ transactionId: this.id }), (err) => {
        if (err) return reject(err);
        resolve();
      });
    });
  }
}
