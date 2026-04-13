import { execSync } from "child_process";
import { randomUUID } from "crypto";
import * as path from "path";
import { FdbGatewayClient, Key, Value } from "../src";

const REPO_ROOT = path.resolve(__dirname, "../../");

function createFdbTenant(name: string): void {
  // Tenant mode is enabled at cluster init (configure tenant_mode=optional_experimental).
  execSync(`docker compose exec -T fdb fdbcli --exec "tenant create ${name}"`, {
    cwd: REPO_ROOT,
    stdio: "pipe",
  });
}

let client: FdbGatewayClient;
let tenantA: string;
let tenantB: string;

beforeAll(() => {
  const addr = process.env.GATEWAY_ADDRESS!;
  client = FdbGatewayClient.connect(addr);
  tenantA = `ts-tenant-a-${randomUUID().slice(0, 8)}`;
  tenantB = `ts-tenant-b-${randomUUID().slice(0, 8)}`;
  createFdbTenant(tenantA);
  createFdbTenant(tenantB);
});

afterAll(() => {
  client.close();
});

test("tenant set/get roundtrip", async () => {
  const key = Key.pack(`tenant-ts-${randomUUID()}`);
  const val = new Value("tenant-value");

  const tr = await client.begin({ tenant: tenantA });
  await tr.set([[key, val]]);
  await tr.commit();

  const tr2 = await client.begin({ tenant: tenantA });
  const results = await tr2.get([key]);
  await tr2.commit();

  expect(results[0]).not.toBeNull();
  expect(results[0]!.bytes.equals(val.bytes)).toBe(true);

  // Same key must not be visible in the root keyspace
  const tr3 = await client.begin();
  const rootResults = await tr3.get([key]);
  await tr3.commit();
  expect(rootResults[0]).toBeNull();
});

test("tenant isolation between tenants", async () => {
  const key = Key.pack(`isolation-${randomUUID()}`);
  const val = new Value("only-in-a");

  const tr = await client.begin({ tenant: tenantA });
  await tr.set([[key, val]]);
  await tr.commit();

  const tr2 = await client.begin({ tenant: tenantB });
  const results = await tr2.get([key]);
  await tr2.commit();
  expect(results[0]).toBeNull();
});
