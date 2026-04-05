import * as grpc from "@grpc/grpc-js";
import type { FdbGatewayClient as ProtoClient } from "./generated/fdb_gateway";
import {
  BeginTransactionRequest,
  FdbGatewayClient as ProtoClientConstructor,
  PingRequest,
} from "./generated/fdb_gateway";
import { PipelineBuilder } from "./pipeline";
import { Transaction } from "./transaction";
import { Key, Value } from "./types";

export { Key, Value };

/**
 * Options accepted by `FdbGatewayClient.connect()`.
 */
export interface ConnectOptions {
  /**
   * PEM-encoded CA certificate.  When provided the client uses TLS and
   * verifies the server certificate against this CA.
   *
   * ```ts
   * import { readFileSync } from "fs";
   * const client = await FdbGatewayClient.connect("localhost:50051", {
   *   tlsCa: readFileSync("certs/ca.crt"),
   * });
   * ```
   */
  tlsCa?: Buffer | string;

  /**
   * JWT bearer token sent as `Authorization: Bearer <token>` on every call.
   *
   * ```ts
   * const client = await FdbGatewayClient.connect("localhost:50051", {
   *   token: "eyJ...",
   * });
   * ```
   */
  token?: string;
}

// ── Internal helpers ─────────────────────────────────────────────────────────

function buildCredentials(opts: ConnectOptions): grpc.ChannelCredentials {
  if (opts.tlsCa !== undefined) {
    const pem =
      typeof opts.tlsCa === "string" ? Buffer.from(opts.tlsCa) : opts.tlsCa;
    return grpc.credentials.createSsl(pem);
  }
  return grpc.credentials.createInsecure();
}

function buildCallCredentials(
  opts: ConnectOptions,
): grpc.CallCredentials | undefined {
  if (!opts.token) return undefined;
  // Compose bearer token as call credentials so they work with SSL too
  return grpc.credentials.createFromMetadataGenerator((_params, callback) => {
    const meta = new grpc.Metadata();
    meta.add("authorization", `Bearer ${opts.token!}`);
    callback(null, meta);
  });
}

// ── Public client class ───────────────────────────────────────────────────────

/**
 * gRPC client for the fdb-gateway service.
 *
 * Supports TLS and JWT bearer token authentication.  The `transactional()`
 * helper automatically retries on FDB conflicts (gRPC `ABORTED` status).
 *
 * @example
 * ```ts
 * // Plaintext
 * const client = FdbGatewayClient.connect("localhost:50051");
 *
 * // TLS
 * const client = FdbGatewayClient.connect("localhost:50051", {
 *   tlsCa: readFileSync("certs/ca.crt"),
 * });
 *
 * // TLS + JWT
 * const client = FdbGatewayClient.connect("localhost:50051", {
 *   tlsCa: readFileSync("certs/ca.crt"),
 *   token: "eyJ...",
 * });
 *
 * // Ping
 * const rtt = await client.ping();
 *
 * // Transaction
 * const tr = await client.begin();
 * await tr.set([[Key.pack("ns", "k"), new Value("hello")]]);
 * await tr.commit();
 *
 * // Pipeline
 * const results = await client.pipeline()
 *   .set([[Key.pack("ns", "k"), new Value("v")]])
 *   .get([Key.pack("ns", "k")])
 *   .execute();
 *
 * client.close();
 * ```
 */
export class FdbGatewayClient {
  private readonly stub: ProtoClient;

  private constructor(
    address: string,
    opts: ConnectOptions = {},
  ) {
    let creds = buildCredentials(opts);
    const callCreds = buildCallCredentials(opts);
    if (callCreds) {
      creds = grpc.credentials.combineChannelCredentials(creds, callCreds);
    }
    this.stub = new ProtoClientConstructor(address, creds);
  }

  /**
   * Create a client connected to `address` (e.g. `"localhost:50051"`).
   *
   * This is synchronous — no network connection is made until the first RPC.
   */
  static connect(address: string, opts: ConnectOptions = {}): FdbGatewayClient {
    return new FdbGatewayClient(address, opts);
  }

  // ── Core RPCs ─────────────────────────────────────────────────────────────

  /**
   * Measure round-trip latency to the gateway.
   *
   * @returns elapsed time in milliseconds
   */
  ping(): Promise<number> {
    const sentAt = Date.now();
    return new Promise((resolve, reject) => {
      this.stub.ping(
        PingRequest.create({ sentAt: sentAt / 1000 }),
        (err, response) => {
          if (err) return reject(err);
          resolve(Date.now() - response.sentAt * 1000);
        },
      );
    });
  }

  /** Open a new server-side FDB transaction. */
  begin(): Promise<Transaction> {
    return new Promise((resolve, reject) => {
      this.stub.beginTransaction(
        BeginTransactionRequest.create({}),
        (err, response) => {
          if (err) return reject(err);
          resolve(new Transaction(this.stub, response.transactionId));
        },
      );
    });
  }

  /**
   * Execute `fn` inside a transaction, retrying on FDB conflict (`ABORTED`).
   *
   * `fn` receives a `Transaction` and must call `commit()` (or `rollback()`)
   * before returning.  On conflict the whole function is re-run with a fresh
   * transaction.
   *
   * @example
   * ```ts
   * await client.transactional(async (tr) => {
   *   const vals = await tr.get([Key.pack("counter")]);
   *   const n = vals[0]?.bytes.readBigInt64BE() ?? 0n;
   *   await tr.set([[Key.pack("counter"), new Value(Buffer.allocUnsafe(8).fill(0))]]);
   *   await tr.commit();
   * });
   * ```
   */
  async transactional<T>(fn: (tr: Transaction) => Promise<T>): Promise<T> {
    for (;;) {
      const tr = await this.begin();
      try {
        return await fn(tr);
      } catch (err: unknown) {
        const grpcErr = err as grpc.ServiceError;
        if (grpcErr?.code === grpc.status.ABORTED) {
          await tr.rollback().catch(() => {}); // best-effort rollback
          continue;
        }
        throw err;
      }
    }
  }

  /**
   * Create a `PipelineBuilder` for executing multiple commands in one
   * round-trip.
   *
   * @example
   * ```ts
   * const results = await client.pipeline()
   *   .set([[Key.pack("ns", "k"), new Value("v")]])
   *   .get([Key.pack("ns", "k")])
   *   .execute();
   * ```
   */
  pipeline(): PipelineBuilder {
    return new PipelineBuilder(this.stub);
  }

  /** Close the underlying gRPC channel. */
  close(): void {
    this.stub.close();
  }
}
