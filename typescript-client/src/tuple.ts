/**
 * Minimal implementation of the FoundationDB tuple layer encoding.
 *
 * Supports the types used as FDB key components:
 *   null, Buffer/Uint8Array (bytes), string (UTF-8), number (safe integer),
 *   bigint, boolean, and nested arrays (sub-tuples).
 *
 * Reference: https://github.com/apple/foundationdb/blob/main/design/tuple.md
 */

export type TupleItem =
  | null
  | Buffer
  | Uint8Array
  | string
  | number
  | bigint
  | boolean;

// Type codes
const NULL_CODE = 0x00;
const BYTES_CODE = 0x01;
const STRING_CODE = 0x02;
const INT_ZERO_CODE = 0x14;
const POS_INT_END = 0x1c;
const NEG_INT_START = 0x0c;
const FALSE_CODE = 0x26;
const TRUE_CODE = 0x27;
const FLOAT_CODE = 0x20;
const DOUBLE_CODE = 0x21;

/** Escape null bytes in a byte sequence per the FDB tuple spec. */
function escapeBytes(buf: Buffer): Buffer {
  const parts: Buffer[] = [];
  let start = 0;
  for (let i = 0; i < buf.length; i++) {
    if (buf[i] === 0x00) {
      parts.push(buf.slice(start, i), Buffer.from([0xff, 0x00]));
      start = i + 1;
    }
  }
  parts.push(buf.slice(start));
  return Buffer.concat(parts);
}

/** Reverse the null-byte escaping. */
function unescapeBytes(buf: Buffer, start: number): [Buffer, number] {
  const result: number[] = [];
  let i = start;
  while (i < buf.length) {
    const b = buf[i];
    if (b === 0x00) {
      break; // end marker
    }
    if (b === 0xff && i + 1 < buf.length && buf[i + 1] === 0x00) {
      result.push(0x00);
      i += 2;
    } else {
      result.push(b);
      i++;
    }
  }
  return [Buffer.from(result), i + 1]; // +1 skips the 0x00 terminator
}

/** Encode a positive integer value (must be >= 0) into the minimum number of bytes. */
function encodePositiveInt(n: bigint): Buffer {
  if (n === 0n) return Buffer.alloc(0);
  const bytes: number[] = [];
  let remaining = n;
  while (remaining > 0n) {
    bytes.unshift(Number(remaining & 0xffn));
    remaining >>= 8n;
  }
  return Buffer.from(bytes);
}

/** Encode a single tuple item and append to the given array. */
function encodeItem(item: TupleItem, out: Buffer[]): void {
  if (item === null) {
    out.push(Buffer.from([NULL_CODE]));
    return;
  }

  if (item instanceof Uint8Array) {
    const buf = Buffer.isBuffer(item) ? item : Buffer.from(item);
    out.push(Buffer.from([BYTES_CODE]), escapeBytes(buf), Buffer.from([0x00]));
    return;
  }

  if (typeof item === "string") {
    const encoded = escapeBytes(Buffer.from(item, "utf8"));
    out.push(Buffer.from([STRING_CODE]), encoded, Buffer.from([0x00]));
    return;
  }

  if (typeof item === "boolean") {
    out.push(Buffer.from([item ? TRUE_CODE : FALSE_CODE]));
    return;
  }

  if (typeof item === "number") {
    if (!Number.isInteger(item)) {
      // Encode as double
      const buf = Buffer.allocUnsafe(8);
      buf.writeDoubleBE(item, 0);
      // XOR transform for sort ordering
      if (item >= 0) {
        buf[0] ^= 0x80;
      } else {
        for (let i = 0; i < 8; i++) buf[i] ^= 0xff;
      }
      out.push(Buffer.from([DOUBLE_CODE]), buf);
      return;
    }
    item = BigInt(item);
  }

  if (typeof item === "bigint") {
    if (item === 0n) {
      out.push(Buffer.from([INT_ZERO_CODE]));
      return;
    }
    if (item > 0n) {
      const encoded = encodePositiveInt(item);
      if (encoded.length > 8) throw new RangeError("Integer too large for FDB tuple encoding");
      out.push(Buffer.from([INT_ZERO_CODE + encoded.length]), encoded);
    } else {
      const absVal = -item;
      const encoded = encodePositiveInt(absVal);
      if (encoded.length > 8) throw new RangeError("Integer too large for FDB tuple encoding");
      // Ones complement of encoded bytes
      const complemented = Buffer.from(encoded.map((b) => b ^ 0xff));
      out.push(Buffer.from([INT_ZERO_CODE - encoded.length]), complemented);
    }
    return;
  }

  throw new TypeError(`Unsupported tuple item type: ${typeof item}`);
}

/** Encode a tuple (array of items) into a Buffer. */
export function packTuple(items: TupleItem[]): Buffer {
  const parts: Buffer[] = [];
  for (const item of items) {
    encodeItem(item, parts);
  }
  return Buffer.concat(parts);
}

/** Decode a FDB-tuple-encoded Buffer into an array of items. */
export function unpackTuple(buf: Buffer): TupleItem[] {
  const result: TupleItem[] = [];
  let i = 0;
  while (i < buf.length) {
    const code = buf[i];

    if (code === NULL_CODE) {
      result.push(null);
      i++;
      continue;
    }

    if (code === BYTES_CODE) {
      const [bytes, end] = unescapeBytes(buf, i + 1);
      result.push(bytes);
      i = end;
      continue;
    }

    if (code === STRING_CODE) {
      const [bytes, end] = unescapeBytes(buf, i + 1);
      result.push(bytes.toString("utf8"));
      i = end;
      continue;
    }

    if (code === INT_ZERO_CODE) {
      result.push(0n);
      i++;
      continue;
    }

    if (code > INT_ZERO_CODE && code <= POS_INT_END) {
      const numBytes = code - INT_ZERO_CODE;
      let val = 0n;
      for (let j = 0; j < numBytes; j++) {
        val = (val << 8n) | BigInt(buf[i + 1 + j]);
      }
      result.push(val);
      i += 1 + numBytes;
      continue;
    }

    if (code >= NEG_INT_START && code < INT_ZERO_CODE) {
      const numBytes = INT_ZERO_CODE - code;
      let val = 0n;
      for (let j = 0; j < numBytes; j++) {
        val = (val << 8n) | BigInt(buf[i + 1 + j] ^ 0xff);
      }
      result.push(-val);
      i += 1 + numBytes;
      continue;
    }

    if (code === FALSE_CODE) {
      result.push(false);
      i++;
      continue;
    }

    if (code === TRUE_CODE) {
      result.push(true);
      i++;
      continue;
    }

    if (code === FLOAT_CODE) {
      const raw = Buffer.from(buf.slice(i + 1, i + 5));
      if (raw[0] & 0x80) {
        raw[0] ^= 0x80;
      } else {
        for (let j = 0; j < 4; j++) raw[j] ^= 0xff;
      }
      result.push(raw.readFloatBE(0));
      i += 5;
      continue;
    }

    if (code === DOUBLE_CODE) {
      const raw = Buffer.from(buf.slice(i + 1, i + 9));
      if (raw[0] & 0x80) {
        raw[0] ^= 0x80;
      } else {
        for (let j = 0; j < 8; j++) raw[j] ^= 0xff;
      }
      result.push(raw.readDoubleBE(0));
      i += 9;
      continue;
    }

    throw new Error(`Unknown FDB tuple type code: 0x${code.toString(16)} at position ${i}`);
  }
  return result;
}
