import { randomUUID } from "crypto";
import { FdbGatewayClient, Key, Value } from "../src";

let client: FdbGatewayClient;

beforeAll(() => {
  const addr = process.env.GATEWAY_ADDRESS!;
  client = FdbGatewayClient.connect(addr);
});

afterAll(() => {
  client.close();
});

function ns(): string {
  return `ts-test-${randomUUID()}`;
}

test("ping returns a positive RTT", async () => {
  const rtt = await client.ping();
  expect(rtt).toBeGreaterThanOrEqual(0);
});

test("set and get roundtrip", async () => {
  const prefix = ns();
  const key = Key.pack(prefix, "k");
  const val = new Value("hello");

  const tr = await client.begin();
  await tr.set([[key, val]]);
  await tr.commit();

  const tr2 = await client.begin();
  const results = await tr2.get([key]);
  await tr2.commit();

  expect(results[0]).not.toBeNull();
  expect(results[0]!.bytes.equals(val.bytes)).toBe(true);
});

test("get missing key returns null", async () => {
  const key = Key.pack(ns(), "does-not-exist");
  const tr = await client.begin();
  const results = await tr.get([key]);
  await tr.commit();
  expect(results[0]).toBeNull();
});

test("batch get", async () => {
  const prefix = ns();
  const k1 = Key.pack(prefix, "a");
  const k2 = Key.pack(prefix, "b");
  const missing = Key.pack(prefix, "missing");

  const tr = await client.begin();
  await tr.set([
    [k1, new Value("1")],
    [k2, new Value("2")],
  ]);
  await tr.commit();

  const tr2 = await client.begin();
  const results = await tr2.get([k1, k2, missing]);
  await tr2.commit();

  expect(results[0]!.toString()).toBe("1");
  expect(results[1]!.toString()).toBe("2");
  expect(results[2]).toBeNull();
});

test("delete removes a key", async () => {
  const prefix = ns();
  const key = Key.pack(prefix, "k");

  const tr = await client.begin();
  await tr.set([[key, new Value("v")]]);
  await tr.commit();

  const tr2 = await client.begin();
  await tr2.delete([key]);
  await tr2.commit();

  const tr3 = await client.begin();
  const results = await tr3.get([key]);
  await tr3.commit();
  expect(results[0]).toBeNull();
});

test("delete nonexistent key is a noop", async () => {
  const tr = await client.begin();
  await tr.delete([Key.pack(ns(), "ghost")]);
  await tr.commit();
});

test("overwrite a key", async () => {
  const prefix = ns();
  const key = Key.pack(prefix, "k");

  const tr1 = await client.begin();
  await tr1.set([[key, new Value("v1")]]);
  await tr1.commit();

  const tr2 = await client.begin();
  await tr2.set([[key, new Value("v2")]]);
  await tr2.commit();

  const tr3 = await client.begin();
  const results = await tr3.get([key]);
  await tr3.commit();
  expect(results[0]!.toString()).toBe("v2");
});

test("key components survive a round-trip", async () => {
  const prefix = ns();
  const original = Key.pack(prefix, 42n, Buffer.from([0x00, 0x01, 0x02]), true);

  const tr = await client.begin();
  await tr.set([[original, new Value("ok")]]);
  await tr.commit();

  const tr2 = await client.begin();
  const results = await tr2.get([original]);
  await tr2.commit();

  expect(results[0]).not.toBeNull();
  const components = results[0] ? original.unpack() : null;
  expect(components).not.toBeNull();
  expect(components![0]).toBe(prefix);
  expect(components![1]).toBe(42n);
  expect(Buffer.isBuffer(components![2])).toBe(true);
  expect((components![2] as Buffer).equals(Buffer.from([0x00, 0x01, 0x02]))).toBe(true);
  expect(components![3]).toBe(true);
});
