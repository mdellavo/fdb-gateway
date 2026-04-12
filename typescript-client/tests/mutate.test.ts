import { FdbGatewayClient } from "../src/client";
import { Key, Value } from "../src/types";

const GATEWAY = process.env.GATEWAY_ADDRESS ?? "localhost:50051";

function le64(n: bigint): Buffer {
  const buf = Buffer.alloc(8);
  buf.writeBigInt64LE(n);
  return buf;
}

function readLe64(v: Value): bigint {
  return v.bytes.readBigInt64LE(0);
}

describe("atomic mutations", () => {
  let client: FdbGatewayClient;

  beforeAll(() => {
    client = FdbGatewayClient.connect(GATEWAY);
  });

  afterAll(() => {
    client.close();
  });

  test("add increments counter", async () => {
    const key = Key.pack("test-add-ts", Math.random().toString(36));

    // Initialize to 0
    const init = await client.begin();
    await init.set([[key, new Value(le64(0n))]]);
    await init.commit();

    // Increment 3 times
    for (let i = 0; i < 3; i++) {
      const tr = await client.begin();
      await tr.add(key, 1n);
      await tr.commit();
    }

    const read = await client.begin();
    const vals = await read.get([key]);
    await read.commit();

    expect(readLe64(vals[0]!)).toBe(3n);
  });

  test("add with negative delta decrements", async () => {
    const key = Key.pack("test-add-dec-ts", Math.random().toString(36));

    const tr = await client.begin();
    await tr.set([[key, new Value(le64(10n))]]);
    await tr.commit();

    const tr2 = await client.begin();
    await tr2.add(key, -3n);
    await tr2.commit();

    const read = await client.begin();
    const vals = await read.get([key]);
    await read.commit();

    expect(readLe64(vals[0]!)).toBe(7n);
  });

  test("bitAnd masks bits", async () => {
    const key = Key.pack("test-bitand-ts", Math.random().toString(36));

    const tr = await client.begin();
    await tr.set([[key, new Value(Buffer.from([0xff]))]]);
    await tr.commit();

    const tr2 = await client.begin();
    await tr2.bitAnd(key, Buffer.from([0x0f]));
    await tr2.commit();

    const read = await client.begin();
    const vals = await read.get([key]);
    await read.commit();

    expect(vals[0]!.bytes).toEqual(Buffer.from([0x0f]));
  });

  test("compareAndClear clears on match", async () => {
    const key = Key.pack("test-cac-match-ts", Math.random().toString(36));

    const tr = await client.begin();
    await tr.set([[key, new Value(Buffer.from("expected"))]]);
    await tr.commit();

    const tr2 = await client.begin();
    await tr2.compareAndClear(key, Buffer.from("expected"));
    await tr2.commit();

    const read = await client.begin();
    const vals = await read.get([key]);
    await read.commit();

    expect(vals[0]).toBeNull();
  });

  test("compareAndClear no-op on mismatch", async () => {
    const key = Key.pack("test-cac-nomatch-ts", Math.random().toString(36));

    const tr = await client.begin();
    await tr.set([[key, new Value(Buffer.from("actual"))]]);
    await tr.commit();

    const tr2 = await client.begin();
    await tr2.compareAndClear(key, Buffer.from("wrong"));
    await tr2.commit();

    const read = await client.begin();
    const vals = await read.get([key]);
    await read.commit();

    expect(vals[0]!.bytes.toString()).toBe("actual");
  });

  test("pipeline add returns mutate result", async () => {
    const key = Key.pack("test-pipe-add-ts", Math.random().toString(36));

    // Initialize
    const init = await client.begin();
    await init.set([[key, new Value(le64(0n))]]);
    await init.commit();

    const results = await client.pipeline().add(key, 5n).execute();

    // results[0] = mutate, results[1] = implicit commit
    expect(results[0]).toEqual({ kind: "mutate" });
    expect(results[1]).toEqual({ kind: "commit" });

    const read = await client.begin();
    const vals = await read.get([key]);
    await read.commit();

    expect(readLe64(vals[0]!)).toBe(5n);
  });
});
