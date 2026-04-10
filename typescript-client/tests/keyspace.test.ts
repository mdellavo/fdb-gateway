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
  return `ks-test-${randomUUID()}`;
}

test("prefix: set and get roundtrip", async () => {
  const prefix = ns();
  const prefixKey = Key.pack(prefix);

  const tr = await client.begin({ prefix: prefixKey });
  await tr.set([[Key.pack("name"), new Value("Alice")]]);
  await tr.commit();

  // Read back through prefixed transaction
  const tr2 = await client.begin({ prefix: prefixKey });
  const vals = await tr2.get([Key.pack("name")]);
  await tr2.commit();
  expect(vals[0]?.bytes.toString()).toBe("Alice");

  // Full key stored correctly — visible via unprefixed transaction
  const tr3 = await client.begin();
  const full = await tr3.get([Key.pack(prefix, "name")]);
  await tr3.commit();
  expect(full[0]?.bytes.toString()).toBe("Alice");
});

test("prefix: isolation between keyspaces", async () => {
  const prefixA = Key.pack(ns());
  const prefixB = Key.pack(ns());

  const tr = await client.begin({ prefix: prefixA });
  await tr.set([[Key.pack("k"), new Value("from-a")]]);
  await tr.commit();

  const tr2 = await client.begin({ prefix: prefixB });
  const vals = await tr2.get([Key.pack("k")]);
  await tr2.commit();
  expect(vals[0]).toBeNull();
});

test("prefix: delete within keyspace", async () => {
  const prefixKey = Key.pack(ns());

  const tr = await client.begin({ prefix: prefixKey });
  await tr.set([[Key.pack("k"), new Value("v")]]);
  await tr.commit();

  const tr2 = await client.begin({ prefix: prefixKey });
  await tr2.delete([Key.pack("k")]);
  await tr2.commit();

  const tr3 = await client.begin({ prefix: prefixKey });
  const vals = await tr3.get([Key.pack("k")]);
  await tr3.commit();
  expect(vals[0]).toBeNull();
});

test("prefix: getRange strips prefix from returned keys", async () => {
  const prefixKey = Key.pack(ns());

  const tr = await client.begin({ prefix: prefixKey });
  await tr.set([
    [Key.pack("a"), new Value("1")],
    [Key.pack("b"), new Value("2")],
    [Key.pack("c"), new Value("3")],
  ]);
  await tr.commit();

  const tr2 = await client.begin({ prefix: prefixKey });
  const rows: Array<[Key, Value]> = [];
  for await (const pair of tr2.getRange(Key.pack("a"), Key.pack("c\x00"))) {
    rows.push(pair);
  }
  await tr2.commit();

  expect(rows).toHaveLength(3);
  expect(rows[0][0].unpack()).toEqual(["a"]);
  expect(rows[1][0].unpack()).toEqual(["b"]);
  expect(rows[2][0].unpack()).toEqual(["c"]);
  expect(rows[0][1].bytes.toString()).toBe("1");
});

test("prefix: no prefix behaves as before", async () => {
  const prefix = ns();
  const key = Key.pack(prefix, "k");

  const tr = await client.begin();
  await tr.set([[key, new Value("hello")]]);
  await tr.commit();

  const tr2 = await client.begin();
  const vals = await tr2.get([key]);
  await tr2.commit();
  expect(vals[0]?.bytes.toString()).toBe("hello");
});
