import { packTuple, type TupleItem, unpackTuple } from "./tuple";

function isTupleItem(item: unknown): item is TupleItem {
  return (
    item === null ||
    typeof item === "string" ||
    typeof item === "bigint" ||
    typeof item === "number" ||
    typeof item === "boolean" ||
    Buffer.isBuffer(item) ||
    item instanceof Uint8Array
  );
}

/**
 * A FoundationDB key encoded with the [FDB tuple layer].
 *
 * Keys are opaque byte strings from the gateway's perspective. Using the FDB
 * tuple layer ensures components sort in their natural order — string, integer,
 * boolean, bytes, and `null` all sort correctly relative to each other and
 * relative to keys that share a common prefix.
 *
 * [FDB tuple layer]: https://github.com/apple/foundationdb/blob/main/design/tuple.md
 *
 * ### Creating keys
 *
 * From tuple components (most common):
 * ```ts
 * const key = Key.pack("users", 42n, "name");
 * ```
 *
 * From raw packed bytes (e.g. a key returned by the gateway):
 * ```ts
 * const key = new Key(someBuffer);
 * ```
 *
 * ### Range boundaries
 *
 * Append `"\x00"` to a prefix string to produce an exclusive upper bound that
 * covers all keys under that prefix:
 * ```ts
 * const low  = Key.pack("users");       // inclusive lower bound
 * const high = Key.pack("users\x00");   // exclusive upper bound
 * ```
 */
export class Key {
  /** The raw FDB-tuple-encoded bytes. */
  readonly packed: Buffer;

  /**
   * Wrap pre-encoded key bytes.
   *
   * Prefer {@link Key.pack} for new keys. Use this constructor only when you
   * already have tuple-packed bytes (e.g. from a `getRange` result).
   *
   * @param packed - Pre-encoded tuple bytes. `Uint8Array` is copied into a
   *   `Buffer` if necessary.
   */
  constructor(packed: Buffer | Uint8Array) {
    this.packed = Buffer.isBuffer(packed) ? packed : Buffer.from(packed);
  }

  /**
   * Encode one or more tuple components into a `Key`.
   *
   * Accepts any mix of {@link TupleItem} types: `string`, `bigint`, `number`,
   * `boolean`, `Buffer` / `Uint8Array`, and `null`.
   *
   * @param items - Tuple components in the desired key order.
   * @returns A new `Key` whose `packed` bytes are the tuple encoding.
   *
   * @example
   * ```ts
   * Key.pack("users", 42n, "profile")
   * Key.pack("metrics", Date.now())
   * Key.pack(null)   // null marker
   * ```
   */
  static pack(...items: TupleItem[]): Key {
    return new Key(packTuple(items));
  }

  /**
   * Encode key parts that may include non-native types, using `encoder` as a
   * fallback for items that are not natively {@link TupleItem}-compatible.
   *
   * Analogous to Python's `Key([...], default=enc)`.
   *
   * @param items - Mixed array of native {@link TupleItem} values and custom
   *   objects. Native items are passed through unchanged; others are converted
   *   via `encoder`.
   * @param encoder - Called for each item that is not a native `TupleItem`.
   *   Must return a `TupleItem`.
   *
   * @example
   * ```ts
   * const key = Key.encode(
   *   ["users", new Date()],
   *   (obj) => (obj as Date).toISOString(),
   * );
   * ```
   */
  static encode(items: unknown[], encoder: (item: unknown) => TupleItem): Key {
    const mapped = items.map((item) => (isTupleItem(item) ? item : encoder(item)));
    return new Key(packTuple(mapped));
  }

  /**
   * Decode this key's packed bytes back into tuple components.
   *
   * @returns The decoded components in the same order they were passed to
   *   {@link Key.pack}. Integer components are returned as `bigint`.
   *
   * @example
   * ```ts
   * const key = Key.pack("users", 42n);
   * key.unpack(); // ["users", 42n]
   * ```
   */
  unpack(): TupleItem[] {
    return unpackTuple(this.packed);
  }

  /** Returns a hex representation of the packed bytes, e.g. `Key(02757365727300)`. */
  toString(): string {
    return `Key(${this.packed.toString("hex")})`;
  }

  /** Returns `true` if `other` has identical packed bytes. */
  equals(other: Key): boolean {
    return this.packed.equals(other.packed);
  }
}

/**
 * A raw byte value stored in FoundationDB.
 *
 * `Value` is intentionally untyped — the gateway stores and returns bytes
 * without interpretation. Encode and decode application-level types yourself
 * (JSON, protobuf, big-endian integers, etc.).
 *
 * @example
 * ```ts
 * // String shorthand — encoded as UTF-8
 * const v1 = new Value("hello");
 *
 * // Raw bytes
 * const buf = Buffer.allocUnsafe(8);
 * buf.writeBigInt64BE(42n);
 * const v2 = new Value(buf);
 *
 * // Read back
 * console.log(v1.toString());            // "hello"
 * console.log(v2.bytes.readBigInt64BE()); // 42n
 * ```
 */
export class Value {
  /** The raw bytes stored in / retrieved from FoundationDB. */
  readonly bytes: Buffer;

  /**
   * Construct a `Value` from an arbitrary type using a provided encoder.
   *
   * Analogous to Python's `Value(obj, default=enc)`.
   *
   * @param value - Any value to encode.
   * @param encoder - Converts `value` to `Buffer`, `Uint8Array`, or `string`.
   *
   * @example
   * ```ts
   * const v = Value.encode(new Date(), (d) => Buffer.from(d.toISOString()));
   * ```
   */
  static encode<T>(value: T, encoder: (obj: T) => Buffer | Uint8Array | string): Value {
    return new Value(encoder(value));
  }

  /**
   * @param bytes - The value contents. A `string` is encoded as UTF-8. A
   *   `Uint8Array` is copied into a `Buffer`. A `Buffer` is used as-is.
   */
  constructor(bytes: Buffer | Uint8Array | string) {
    if (typeof bytes === "string") {
      this.bytes = Buffer.from(bytes, "utf8");
    } else if (Buffer.isBuffer(bytes)) {
      this.bytes = bytes;
    } else {
      this.bytes = Buffer.from(bytes);
    }
  }

  /**
   * Decode the bytes as a string.
   *
   * @param encoding - Node.js `BufferEncoding`. Defaults to `"utf8"`.
   */
  toString(encoding: BufferEncoding = "utf8"): string {
    return this.bytes.toString(encoding);
  }

  /** Returns `true` if `other` has identical bytes. */
  equals(other: Value): boolean {
    return this.bytes.equals(other.bytes);
  }
}

/**
 * A single entry returned by {@link Transaction.getMappedRange}.
 *
 * Contains the primary key/value matched by the range scan, the actual
 * secondary range FDB resolved, and all key-value pairs from the secondary scan.
 */
export interface MappedKeyValue {
  /** The matched primary key (prefix-stripped). */
  key: Key;
  /** The matched primary value. */
  value: Value;
  /** Actual beginning of the secondary range FDB scanned (prefix-stripped). */
  beginRange: Key;
  /** Actual end of the secondary range FDB scanned (prefix-stripped). */
  endRange: Key;
  /** Key-value pairs from the secondary range scan (keys prefix-stripped). */
  mapped: Array<[Key, Value]>;
}

export { type TupleItem };

/**
 * Return the first key lexicographically greater than all keys sharing `key`
 * as a byte prefix — equivalent to FDB's `strinc`.
 *
 * Increments the last non-`0xFF` byte and truncates any trailing `0xFF` bytes.
 * Throws if every byte is `0xFF` (impossible for valid FDB tuple-packed keys).
 *
 * @internal Used by `getRangePrefix` and `clearRangePrefix`.
 */
export function strinc(key: Buffer): Buffer {
  let i = key.length - 1;
  while (i >= 0 && key[i] === 0xff) {
    i--;
  }
  if (i < 0) throw new Error("key must contain at least one byte that is not 0xFF");
  const result = Buffer.alloc(i + 1);
  key.copy(result, 0, 0, i + 1);
  result[i]++;
  return result;
}

/**
 * Per-transaction counters returned by {@link Transaction.commit}.
 *
 * All counts reflect activity within a single transaction attempt (the last
 * successful one when using {@link FdbGatewayClient.transactional}).
 */
export interface TransactionMetrics {
  /** Total keys passed to {@link Transaction.get} calls. */
  keysRead: number;
  /** Total entries passed to {@link Transaction.set} calls. */
  keysWritten: number;
  /** Total keys passed to {@link Transaction.delete} calls. */
  keysDeleted: number;
  /** Total key-value pairs yielded by {@link Transaction.getRange}. */
  rangeResults: number;
  /** Duration of the `Commit` RPC in milliseconds. */
  commitLatencyMs: number;
  /** Retries before this attempt succeeded (0 unless via `transactional()`). */
  conflictRetries: number;
  /**
   * The 10-byte committed versionstamp, or `null` for read-only transactions
   * (FDB does not assign a commit version to transactions that only read).
   * Always set for write transactions (any call to `set`, `delete`,
   * `clearRange`, or any mutation).
   */
  versionstamp: Buffer | null;
}
