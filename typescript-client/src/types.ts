import { packTuple, type TupleItem, unpackTuple } from "./tuple";

/**
 * A FoundationDB key represented as FDB tuple-packed bytes.
 *
 * Create from tuple components:
 *   `Key.pack("users", 42n, "name")`
 *
 * Create from raw packed bytes:
 *   `new Key(buffer)`
 *
 * Inspect components:
 *   `key.unpack()  // → ["users", 42n, "name"]`
 */
export class Key {
  readonly packed: Buffer;

  constructor(packed: Buffer | Uint8Array) {
    this.packed = Buffer.isBuffer(packed) ? packed : Buffer.from(packed);
  }

  /** Encode tuple components into a Key using the FDB tuple layer. */
  static pack(...items: TupleItem[]): Key {
    return new Key(packTuple(items));
  }

  /** Decode this key's packed bytes back to tuple components. */
  unpack(): TupleItem[] {
    return unpackTuple(this.packed);
  }

  toString(): string {
    return `Key(${this.packed.toString("hex")})`;
  }

  equals(other: Key): boolean {
    return this.packed.equals(other.packed);
  }
}

/**
 * A raw byte value stored in FoundationDB.
 */
export class Value {
  readonly bytes: Buffer;

  constructor(bytes: Buffer | Uint8Array | string) {
    if (typeof bytes === "string") {
      this.bytes = Buffer.from(bytes, "utf8");
    } else if (Buffer.isBuffer(bytes)) {
      this.bytes = bytes;
    } else {
      this.bytes = Buffer.from(bytes);
    }
  }

  /** Interpret the value as a UTF-8 string. */
  toString(encoding: BufferEncoding = "utf8"): string {
    return this.bytes.toString(encoding);
  }

  equals(other: Value): boolean {
    return this.bytes.equals(other.bytes);
  }
}

export { type TupleItem };
