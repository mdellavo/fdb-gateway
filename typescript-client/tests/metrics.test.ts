import { randomUUID } from "crypto";
import { FdbGatewayClient, Key, Value } from "../src";
import type { TransactionMetrics } from "../src";

let client: FdbGatewayClient;

beforeAll(() => {
  const addr = process.env.GATEWAY_ADDRESS!;
  client = FdbGatewayClient.connect(addr);
});

afterAll(() => {
  client.close();
});

function ns(): string {
  return `ts-metrics-${randomUUID()}`;
}

test("metrics: keys_written and keys_read counts", async () => {
  const prefix = ns();
  const k1 = Key.pack(prefix, "k1");
  const k2 = Key.pack(prefix, "k2");

  const tr = await client.begin();
  await tr.set([
    [k1, new Value("v1")],
    [k2, new Value("v2")],
  ]);
  await tr.get([k1]);
  const metrics: TransactionMetrics = await tr.commit();

  expect(metrics.keysWritten).toBe(2);
  expect(metrics.keysRead).toBe(1);
  expect(metrics.keysDeleted).toBe(0);
  expect(metrics.rangeResults).toBe(0);
  expect(metrics.conflictRetries).toBe(0);
});

test("metrics: keys_deleted count", async () => {
  const prefix = ns();
  const key = Key.pack(prefix, "k");

  const tr = await client.begin();
  await tr.set([[key, new Value("v")]]);
  await tr.delete([key]);
  const metrics = await tr.commit();

  expect(metrics.keysWritten).toBe(1);
  expect(metrics.keysDeleted).toBe(1);
});

test("metrics: commit_latency_ms is positive", async () => {
  const tr = await client.begin();
  await tr.set([[Key.pack(ns(), "k"), new Value("v")]]);
  const metrics = await tr.commit();

  expect(metrics.commitLatencyMs).toBeGreaterThan(0);
});

test("metrics: rangeResults counts items yielded by getRange", async () => {
  const prefix = ns();

  const tr = await client.begin();
  await tr.set([
    [Key.pack(prefix, "a"), new Value("1")],
    [Key.pack(prefix, "b"), new Value("2")],
    [Key.pack(prefix, "c"), new Value("3")],
  ]);
  await tr.commit();

  const tr2 = await client.begin();
  const items: Array<[Key, Value]> = [];
  for await (const item of tr2.getRange(Key.pack(prefix, "a"), Key.pack(prefix, "c\x00"))) {
    items.push(item);
  }
  const metrics = await tr2.commit();

  expect(items).toHaveLength(3);
  expect(metrics.rangeResults).toBe(3);
});

test("metrics: conflict_retries is 0 for a clean transactional call", async () => {
  const prefix = ns();

  const metrics = await client.transactional(async (tr) => {
    await tr.set([[Key.pack(prefix, "k"), new Value("v")]]);
    return tr.commit();
  });

  expect(metrics.conflictRetries).toBe(0);
  expect(metrics.keysWritten).toBe(1);
});

test("metrics: multiple get calls accumulate key count", async () => {
  const prefix = ns();

  const tr = await client.begin();
  await tr.set([
    [Key.pack(prefix, "a"), new Value("1")],
    [Key.pack(prefix, "b"), new Value("2")],
  ]);
  await tr.commit();

  const tr2 = await client.begin();
  await tr2.get([Key.pack(prefix, "a")]);
  await tr2.get([Key.pack(prefix, "b")]);
  const metrics = await tr2.commit();

  expect(metrics.keysRead).toBe(2);
});
