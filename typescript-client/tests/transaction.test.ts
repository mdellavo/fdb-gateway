import { randomUUID } from "crypto";
import { FdbGatewayClient, Key, Value } from "../src";

let client: FdbGatewayClient;

beforeAll(() => {
  client = FdbGatewayClient.connect(process.env.GATEWAY_ADDRESS!);
});

afterAll(() => {
  client.close();
});

const ns = () => `ts-tr-${randomUUID()}`;

test("rollback discards writes", async () => {
  const key = Key.pack(ns(), "k");

  const tr = await client.begin();
  await tr.set([[key, new Value("v")]]);
  await tr.rollback();

  const tr2 = await client.begin();
  const results = await tr2.get([key]);
  await tr2.commit();
  expect(results[0]).toBeNull();
});

test("double rollback is a noop", async () => {
  const tr = await client.begin();
  await tr.rollback();
  await expect(tr.rollback()).resolves.toBeUndefined();
});

test("use after commit throws", async () => {
  const tr = await client.begin();
  await tr.commit();
  await expect(tr.get([Key.pack(ns(), "k")])).rejects.toThrow(
    "already committed or rolled back",
  );
});

test("transactional helper commits on success", async () => {
  const key = Key.pack(ns(), "k");

  await client.transactional(async (tr) => {
    await tr.set([[key, new Value("hello")]]);
    await tr.commit();
  });

  const tr = await client.begin();
  const results = await tr.get([key]);
  await tr.commit();
  expect(results[0]!.toString()).toBe("hello");
});

test("transactional helper rolls back on error", async () => {
  const key = Key.pack(ns(), "k");

  await expect(
    client.transactional(async (tr) => {
      await tr.set([[key, new Value("never")]]);
      throw new Error("intentional error");
    }),
  ).rejects.toThrow("intentional error");

  const tr = await client.begin();
  const results = await tr.get([key]);
  await tr.commit();
  expect(results[0]).toBeNull();
});

test("read and write in the same transaction", async () => {
  const prefix = ns();
  const k1 = Key.pack(prefix, "a");
  const k2 = Key.pack(prefix, "b");

  // Seed k1
  const setup = await client.begin();
  await setup.set([[k1, new Value("seed")]]);
  await setup.commit();

  // Read k1, write k2 in one transaction
  const tr = await client.begin();
  const vals = await tr.get([k1]);
  await tr.set([[k2, new Value(vals[0]!.toString() + "-derived")]]);
  await tr.commit();

  const read = await client.begin();
  const results = await read.get([k2]);
  await read.commit();
  expect(results[0]!.toString()).toBe("seed-derived");
});
