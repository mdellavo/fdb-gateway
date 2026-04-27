import { Key, Value } from "../src";

class MyDate {
  constructor(readonly iso: string) {}
}

describe("Value.encode", () => {
  test("encodes custom type via encoder returning Buffer", () => {
    const d = new Date("2024-01-15T12:00:00.000Z");
    const v = Value.encode(d, (dt) => Buffer.from(dt.toISOString()));
    expect(v.toString()).toBe("2024-01-15T12:00:00.000Z");
  });

  test("encodes custom type via encoder returning string", () => {
    const v = Value.encode(42, (n) => String(n));
    expect(v.toString()).toBe("42");
  });

  test("encodes custom type via encoder returning Uint8Array", () => {
    const arr = new Uint8Array([1, 2, 3]);
    const v = Value.encode(arr, (a) => a);
    expect(v.bytes).toEqual(Buffer.from([1, 2, 3]));
  });

  test("round-trips through standard constructor", () => {
    const original = new Date("2024-06-01T00:00:00.000Z");
    const v = Value.encode(original, (d) => Buffer.from(d.toISOString()));
    const decoded = new Date(v.toString());
    expect(decoded.getTime()).toBe(original.getTime());
  });
});

describe("Key.encode", () => {
  test("native TupleItems are passed through without encoder", () => {
    const encoderCalls: unknown[] = [];
    const key = Key.encode(["users", 42n, true, null], (item) => {
      encoderCalls.push(item);
      return String(item);
    });
    expect(encoderCalls).toHaveLength(0);
    const unpacked = key.unpack();
    expect(unpacked[0]).toBe("users");
    expect(unpacked[1]).toBe(42n);
    expect(unpacked[2]).toBe(true);
    expect(unpacked[3]).toBeNull();
  });

  test("encoder is called for non-native types", () => {
    const d = new MyDate("2024-01-15");
    const key = Key.encode(["events", d], (item) => (item as MyDate).iso);
    const unpacked = key.unpack();
    expect(unpacked[0]).toBe("events");
    expect(unpacked[1]).toBe("2024-01-15");
  });

  test("mixed native and custom types", () => {
    const d = new MyDate("2024-06-01");
    const key = Key.encode(["ns", 99n, d, "suffix"], (item) => (item as MyDate).iso);
    const unpacked = key.unpack();
    expect(unpacked).toEqual(["ns", 99n, "2024-06-01", "suffix"]);
  });

  test("Buffer values are treated as native", () => {
    const buf = Buffer.from([0x01, 0x02]);
    const key = Key.encode([buf], () => "should not be called");
    const unpacked = key.unpack();
    expect(unpacked[0]).toEqual(buf);
  });

  test("Uint8Array values are treated as native", () => {
    const arr = new Uint8Array([0xab, 0xcd]);
    const key = Key.encode([arr], () => "should not be called");
    const unpacked = key.unpack();
    expect(Buffer.from(unpacked[0] as Uint8Array)).toEqual(Buffer.from(arr));
  });

  test("produces same bytes as Key.pack for native-only items", () => {
    const direct = Key.pack("users", 42n);
    const encoded = Key.encode(["users", 42n], () => null);
    expect(encoded.packed).toEqual(direct.packed);
  });
});
