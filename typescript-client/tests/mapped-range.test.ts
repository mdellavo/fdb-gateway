import { randomUUID } from "crypto";
import { FdbGatewayClient, Key, Value, type MappedKeyValue } from "../src";
import { packTuple } from "../src/tuple";

// Layout:
//   data  keys: ("data",  ns, i)  → "val<i>"
//   index keys: ("index", ns, i)  → ""
//
// Mapper: packTuple(["data", ns, "{K[2]}", "{...}"])
//   For each index key ("index", ns, i), fetches all keys under ("data", ns, i, ...)

let client: FdbGatewayClient;

beforeAll(() => {
  client = FdbGatewayClient.connect(process.env.GATEWAY_ADDRESS!);
});

afterAll(() => {
  client.close();
});

const ns = () => `ts-mpr-${randomUUID()}`;

async function seedData(nsStr: string): Promise<void> {
  const tr = await client.begin();
  const entries: Array<[Key, Value]> = [];
  for (let i = 0n; i < 5n; i++) {
    entries.push([Key.pack("data", nsStr, i), new Value(`val${i}`)]);
    entries.push([Key.pack("index", nsStr, i), new Value("")]);
  }
  await tr.set(entries);
  await tr.commit();
}

function makeMapper(nsStr: string): Buffer {
  return Buffer.from(packTuple(["data", nsStr, "{K[2]}", "{...}"]));
}

function checkResults(results: MappedKeyValue[]): void {
  expect(results).toHaveLength(5);
  const seen: bigint[] = [];
  for (const mkv of results) {
    // primary key = ("index", ns, i)
    const [, , i] = mkv.key.unpack() as [string, string, bigint];
    expect(mkv.mapped).toHaveLength(1);
    const [dk, dv] = mkv.mapped[0];
    const [, , di] = dk.unpack() as [string, string, bigint];
    expect(di).toBe(i);
    expect(dv.toString()).toBe(`val${i}`);
    seen.push(i);
  }
  expect(seen.sort()).toEqual([0n, 1n, 2n, 3n, 4n]);
}

test("getMappedRange basic index lookup", async () => {
  const nsStr = ns();
  await seedData(nsStr);

  const mapper = makeMapper(nsStr);
  const low = Key.pack("index", nsStr);
  const high = Key.pack("index", nsStr + "\x00");

  const tr = await client.begin();
  const results: MappedKeyValue[] = [];
  for await (const mkv of tr.getMappedRange(low, high, mapper)) {
    results.push(mkv);
  }
  await tr.commit();

  checkResults(results);
});
