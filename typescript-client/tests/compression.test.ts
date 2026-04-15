/**
 * Compression smoke test.
 *
 * Round-trips a 64 KB value over the gzip-compressed channel to verify that
 * both the server (accept/send_compressed) and the client
 * (grpc.default_compression_algorithm) are wired up correctly.
 */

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

test("round-trips a 64 KB value over a gzip-compressed channel", async () => {
  const prefix = `compression-${randomUUID()}`;
  const key = Key.pack(prefix, "large");
  const largeVal = new Value(Buffer.alloc(64 * 1024, 0x42));

  const tr = await client.begin();
  await tr.set([[key, largeVal]]);
  await tr.commit();

  const tr2 = await client.begin();
  const results = await tr2.get([key]);
  await tr2.commit();

  expect(results[0]).not.toBeNull();
  expect(results[0]!.bytes.equals(largeVal.bytes)).toBe(true);
});
