import { randomUUID } from "crypto";
import { FdbGatewayClient, Key, Value } from "../src";

let client: FdbGatewayClient;

beforeAll(() => {
  client = FdbGatewayClient.connect(process.env.GATEWAY_ADDRESS!);
});

afterAll(() => {
  client.close();
});

test("watch fires when key is modified", async () => {
  const key = Key.pack(`ts-watch-${randomUUID()}`);
  const initial = new Value("initial");
  const changed = new Value("changed");

  // Write an initial value.
  const trInit = await client.begin();
  await trInit.set([[key, initial]]);
  await trInit.commit();

  // Modify the key after a short delay so the watch has time to register.
  const modifyAfterDelay = async (): Promise<void> => {
    await new Promise((r) => setTimeout(r, 100));
    const tr = await client.begin();
    await tr.set([[key, changed]]);
    await tr.commit();
  };

  await Promise.race([
    Promise.all([client.watch(key), modifyAfterDelay()]),
    new Promise<never>((_, reject) =>
      setTimeout(() => reject(new Error("watch timed out after 10s")), 10_000),
    ),
  ]);
});

test("watch fires when a new key is created", async () => {
  // Watch a key that doesn't exist yet.
  const key = Key.pack(`ts-watch-new-${randomUUID()}`);

  const createAfterDelay = async (): Promise<void> => {
    await new Promise((r) => setTimeout(r, 100));
    const tr = await client.begin();
    await tr.set([[key, new Value("created")]]);
    await tr.commit();
  };

  await Promise.race([
    Promise.all([client.watch(key), createAfterDelay()]),
    new Promise<never>((_, reject) =>
      setTimeout(() => reject(new Error("watch timed out after 10s")), 10_000),
    ),
  ]);
});
