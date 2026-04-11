import { randomUUID } from "crypto";
import { FdbGatewayClient, Key, Value } from "../src";
import type { PipelineGetResult, PipelineGetRangeResult } from "../src/pipeline";

let client: FdbGatewayClient;

beforeAll(() => {
  const addr = process.env.GATEWAY_ADDRESS!;
  client = FdbGatewayClient.connect(addr);
});

afterAll(() => {
  client.close();
});

function ns(): string {
  return `ts-snap-${randomUUID()}`;
}

test("snapshot get: returns correct value", async () => {
  const prefix = ns();
  const k = Key.pack(prefix, "k");

  const setup = await client.begin();
  await setup.set([[k, new Value("snap-val")]]);
  await setup.commit();

  const tr = await client.begin();
  const [val] = await tr.get([k], { snapshot: true });
  await tr.commit();

  expect(val?.toString()).toBe("snap-val");
});

test("snapshot get: missing key returns null", async () => {
  const prefix = ns();
  const k = Key.pack(prefix, "missing");

  const tr = await client.begin();
  const [val] = await tr.get([k], { snapshot: true });
  await tr.commit();

  expect(val).toBeNull();
});

test("snapshot get: default behavior (no opts) unchanged", async () => {
  const prefix = ns();
  const k = Key.pack(prefix, "k");

  const setup = await client.begin();
  await setup.set([[k, new Value("default-val")]]);
  await setup.commit();

  const tr = await client.begin();
  const [val] = await tr.get([k]);
  await tr.commit();

  expect(val?.toString()).toBe("default-val");
});

test("snapshot getRange: returns all matching pairs", async () => {
  const prefix = ns();
  const low = Key.pack(prefix, "a");
  const high = Key.pack(prefix, "c\x00");

  const setup = await client.begin();
  await setup.set([
    [Key.pack(prefix, "a"), new Value("1")],
    [Key.pack(prefix, "b"), new Value("2")],
    [Key.pack(prefix, "c"), new Value("3")],
  ]);
  await setup.commit();

  const tr = await client.begin();
  const results: Array<[Key, Value]> = [];
  for await (const pair of tr.getRange(low, high, { snapshot: true })) {
    results.push(pair);
  }
  await tr.commit();

  expect(results).toHaveLength(3);
  expect(results[0][1].toString()).toBe("1");
  expect(results[1][1].toString()).toBe("2");
  expect(results[2][1].toString()).toBe("3");
});

test("pipeline snapshot get: returns correct value", async () => {
  const prefix = ns();
  const k = Key.pack(prefix, "k");

  const setup = await client.begin();
  await setup.set([[k, new Value("pipeline-snap")]]);
  await setup.commit();

  const results = await client.pipeline().get([k], { snapshot: true }).execute();

  // results[0] = get, results[1] = implicit commit
  const getResult = results[0] as PipelineGetResult;
  expect(getResult.kind).toBe("get");
  expect(getResult.values[0]?.toString()).toBe("pipeline-snap");
});

test("pipeline snapshot getRange: returns matching pairs", async () => {
  const prefix = ns();

  const setup = await client.begin();
  await setup.set([
    [Key.pack(prefix, "x"), new Value("1")],
    [Key.pack(prefix, "y"), new Value("2")],
  ]);
  await setup.commit();

  const results = await client
    .pipeline()
    .getRange(Key.pack(prefix, "x"), Key.pack(prefix, "y\x00"), { snapshot: true })
    .execute();

  const gr = results[0] as PipelineGetRangeResult;
  expect(gr.kind).toBe("getRange");
  expect(gr.entries).toHaveLength(2);
});
