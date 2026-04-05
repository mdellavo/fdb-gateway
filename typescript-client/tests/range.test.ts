import { randomUUID } from "crypto";
import { FdbGatewayClient, Key, Value } from "../src";

let client: FdbGatewayClient;

beforeAll(() => {
  client = FdbGatewayClient.connect(process.env.GATEWAY_ADDRESS!);
});

afterAll(() => {
  client.close();
});

const ns = () => `ts-rng-${randomUUID()}`;

async function seedRange(
  prefix: string,
  keys: string[],
): Promise<void> {
  const tr = await client.begin();
  await tr.set(
    keys.map((k) => [Key.pack(prefix, k), new Value(k)] as [Key, Value]),
  );
  await tr.commit();
}

test("getRange returns all keys in order", async () => {
  const prefix = ns();
  await seedRange(prefix, ["a", "b", "c", "d", "e"]);

  const low = Key.pack(prefix);
  const high = Key.pack(prefix + "\x00");

  const tr = await client.begin();
  const entries: Array<[Key, Value]> = [];
  for await (const kv of tr.getRange(low, high)) {
    entries.push(kv);
  }
  await tr.commit();

  expect(entries).toHaveLength(5);
  for (let i = 0; i < entries.length; i++) {
    const components = entries[i][0].unpack();
    expect(components[0]).toBe(prefix);
    expect(components[1]).toBe(["a", "b", "c", "d", "e"][i]);
    expect(entries[i][1].toString()).toBe(["a", "b", "c", "d", "e"][i]);
  }
});

test("getRange with limit", async () => {
  const prefix = ns();
  await seedRange(prefix, ["a", "b", "c", "d", "e"]);

  const low = Key.pack(prefix);
  const high = Key.pack(prefix + "\x00");

  const tr = await client.begin();
  const entries: Array<[Key, Value]> = [];
  for await (const kv of tr.getRange(low, high, { limit: 3 })) {
    entries.push(kv);
  }
  await tr.commit();

  expect(entries).toHaveLength(3);
  expect(entries[0][1].toString()).toBe("a");
  expect(entries[2][1].toString()).toBe("c");
});

test("getRange descending", async () => {
  const prefix = ns();
  await seedRange(prefix, ["a", "b", "c"]);

  const low = Key.pack(prefix);
  const high = Key.pack(prefix + "\x00");

  const tr = await client.begin();
  const entries: Array<[Key, Value]> = [];
  for await (const kv of tr.getRange(low, high, { descending: true })) {
    entries.push(kv);
  }
  await tr.commit();

  expect(entries).toHaveLength(3);
  expect(entries[0][1].toString()).toBe("c");
  expect(entries[2][1].toString()).toBe("a");
});

test("getRange empty range returns nothing", async () => {
  const prefix = ns();
  const low = Key.pack(prefix);
  const high = Key.pack(prefix + "\x00");

  const tr = await client.begin();
  const entries: Array<[Key, Value]> = [];
  for await (const kv of tr.getRange(low, high)) {
    entries.push(kv);
  }
  await tr.commit();

  expect(entries).toHaveLength(0);
});

test("getRange high is exclusive", async () => {
  const prefix = ns();
  await seedRange(prefix, ["a", "b", "c"]);

  // Set high = Key.pack(prefix, "b") — "b" itself should NOT be included
  const low = Key.pack(prefix);
  const high = Key.pack(prefix, "b");

  const tr = await client.begin();
  const entries: Array<[Key, Value]> = [];
  for await (const kv of tr.getRange(low, high)) {
    entries.push(kv);
  }
  await tr.commit();

  expect(entries).toHaveLength(1);
  expect(entries[0][1].toString()).toBe("a");
});
