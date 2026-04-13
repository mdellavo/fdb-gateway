import { randomUUID } from "crypto";
import { FdbGatewayClient, Key, Value } from "../src";
import type { PipelineCommitResult, PipelineGetRangeResult, PipelineGetResult } from "../src";

let client: FdbGatewayClient;

beforeAll(() => {
  client = FdbGatewayClient.connect(process.env.GATEWAY_ADDRESS!);
});

afterAll(() => {
  client.close();
});

const ns = () => `ts-pl-${randomUUID()}`;

test("pipeline set then get (implicit commit)", async () => {
  const prefix = ns();
  const k1 = Key.pack(prefix, "k1");
  const k2 = Key.pack(prefix, "k2");

  const results = await client
    .pipeline()
    .set([
      [k1, new Value("v1")],
      [k2, new Value("v2")],
    ])
    .get([k1, k2])
    .execute();

  // [0] set, [1] get, [2] implicit commit
  expect(results).toHaveLength(3);
  expect(results[0].kind).toBe("set");
  expect(results[2].kind).toBe("commit");

  const getResult = results[1] as PipelineGetResult;
  expect(getResult.kind).toBe("get");
  expect(getResult.values[0]!.toString()).toBe("v1");
  expect(getResult.values[1]!.toString()).toBe("v2");
});

test("pipeline with explicit commit", async () => {
  const prefix = ns();
  const key = Key.pack(prefix, "k");

  const results = await client
    .pipeline()
    .set([[key, new Value("explicit")]])
    .get([key])
    .commit()
    .execute();

  expect(results).toHaveLength(3);
  expect(results[2].kind).toBe("commit");

  const getResult = results[1] as PipelineGetResult;
  expect(getResult.values[0]!.toString()).toBe("explicit");
});

test("pipeline delete", async () => {
  const prefix = ns();
  const key = Key.pack(prefix, "k");

  // First set the key
  await client
    .pipeline()
    .set([[key, new Value("to-delete")]])
    .execute();

  // Delete it
  const results = await client.pipeline().delete([key]).get([key]).execute();

  expect(results[0].kind).toBe("delete");
  const getResult = results[1] as PipelineGetResult;
  expect(getResult.values[0]).toBeNull();
});

test("pipeline get_range", async () => {
  const prefix = ns();

  // Seed some keys
  await client
    .pipeline()
    .set([
      [Key.pack(prefix, "a"), new Value("1")],
      [Key.pack(prefix, "b"), new Value("2")],
      [Key.pack(prefix, "c"), new Value("3")],
    ])
    .execute();

  const low = Key.pack(prefix);
  const high = Key.pack(prefix + "\x00");

  const results = await client.pipeline().getRange(low, high).execute();

  const rangeResult = results[0] as PipelineGetRangeResult;
  expect(rangeResult.kind).toBe("getRange");
  expect(rangeResult.entries).toHaveLength(3);
  expect(rangeResult.entries[0][1].toString()).toBe("1");
  expect(rangeResult.entries[2][1].toString()).toBe("3");
});

test("pipeline missing keys return null in get", async () => {
  const prefix = ns();
  const existing = Key.pack(prefix, "exists");
  const missing = Key.pack(prefix, "missing");

  const results = await client
    .pipeline()
    .set([[existing, new Value("here")]])
    .get([existing, missing])
    .execute();

  const getResult = results[1] as PipelineGetResult;
  expect(getResult.values[0]!.toString()).toBe("here");
  expect(getResult.values[1]).toBeNull();
});

test("pipeline is committed — values visible after execute()", async () => {
  const prefix = ns();
  const key = Key.pack(prefix, "durable");

  await client
    .pipeline()
    .set([[key, new Value("persisted")]])
    .execute();

  // Verify with a regular transaction
  const tr = await client.begin();
  const vals = await tr.get([key]);
  await tr.commit();
  expect(vals[0]!.toString()).toBe("persisted");
});

test("pipeline implicit commit returns 10-byte versionstamp", async () => {
  const prefix = ns();
  const results = await client
    .pipeline()
    .set([[Key.pack(prefix, "k"), new Value("v")]])
    .execute();

  const commit = results[results.length - 1] as PipelineCommitResult;
  expect(commit.kind).toBe("commit");
  expect(commit.versionstamp).not.toBeNull();
  expect(commit.versionstamp!.length).toBe(10);
});

test("pipeline explicit commit returns 10-byte versionstamp", async () => {
  const prefix = ns();
  const results = await client
    .pipeline()
    .set([[Key.pack(prefix, "k"), new Value("v")]])
    .commit()
    .execute();

  const commit = results[results.length - 1] as PipelineCommitResult;
  expect(commit.kind).toBe("commit");
  expect(commit.versionstamp).not.toBeNull();
  expect(commit.versionstamp!.length).toBe(10);
});
