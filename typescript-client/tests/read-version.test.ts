import { randomUUID } from "crypto";
import { FdbGatewayClient, Key, Value } from "../src";

let client: FdbGatewayClient;

beforeAll(() => {
  client = FdbGatewayClient.connect(process.env.GATEWAY_ADDRESS!);
});

afterAll(() => {
  client.close();
});

const ns = () => `ts-rv-${randomUUID()}`;

test("getReadVersion returns a positive number", async () => {
  const tr = await client.begin();
  const version = await tr.getReadVersion();
  await tr.rollback();

  expect(version).toBeGreaterThan(0);
});

test("setReadVersion pins the snapshot", async () => {
  const prefix = ns();
  const key = Key.pack(prefix, "k");

  // Write "v1".
  await client
    .pipeline()
    .set([[key, new Value("v1")]])
    .execute();

  // Capture a read version after v1 is committed.
  const tr1 = await client.begin();
  const pinned = await tr1.getReadVersion();
  await tr1.rollback();

  // Overwrite with "v2".
  await client
    .pipeline()
    .set([[key, new Value("v2")]])
    .execute();

  // A transaction pinned to the old version should still see "v1".
  const tr3 = await client.begin();
  await tr3.setReadVersion(pinned);
  const vals = await tr3.get([key]);
  await tr3.rollback();

  expect(vals[0]).not.toBeNull();
  expect(vals[0]!.toString()).toBe("v1");
});
