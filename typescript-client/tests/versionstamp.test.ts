import { randomUUID } from "crypto";
import { FdbGatewayClient, Key, Value } from "../src";

let client: FdbGatewayClient;

beforeAll(() => {
  client = FdbGatewayClient.connect(process.env.GATEWAY_ADDRESS!);
});

afterAll(() => {
  client.close();
});

/**
 * Build raw key bytes for a SET_VERSIONSTAMPED_KEY mutation.
 *
 * Layout: tuple-packed prefix + 10-byte placeholder + 4-byte LE offset.
 * The offset is the byte position of the placeholder within the key.
 */
function stampedKey(ns: string): Key {
  const prefix = Key.pack(`ts-vs-${ns}`);
  const placeholder = Buffer.alloc(10, 0);
  const offsetBuf = Buffer.allocUnsafe(4);
  offsetBuf.writeUInt32LE(prefix.packed.length);
  return new Key(Buffer.concat([prefix.packed, placeholder, offsetBuf]));
}

test("commit returns 10-byte versionstamp when versionstamped mutation used", async () => {
  const tr = await client.begin();
  await tr.setVersionstampedKey(stampedKey(randomUUID()), new Value("stamped"));
  const metrics = await tr.commit();

  expect(metrics.versionstamp).not.toBeNull();
  expect(metrics.versionstamp!.length).toBe(10);
});

test("commit returns 10-byte versionstamp for a plain write", async () => {
  // All committed write transactions receive a versionstamp from FDB.
  const tr = await client.begin();
  await tr.set([[Key.pack(`ts-vs-plain-${randomUUID()}`), new Value("v")]]);
  const metrics = await tr.commit();

  expect(metrics.versionstamp).not.toBeNull();
  expect(metrics.versionstamp!.length).toBe(10);
});
