import * as grpc from "@grpc/grpc-js";
import type { FdbGatewayClient as ProtoClient } from "./generated/fdb_gateway";
import {
  BeginTransactionRequest,
  FdbGatewayClient as ProtoClientConstructor,
  Key as ProtoKey,
  PingRequest,
  TransactionOptions as ProtoTransactionOptions,
  WatchRequest,
} from "./generated/fdb_gateway";
import { PipelineBuilder } from "./pipeline";
import { Transaction } from "./transaction";
import { Key, Value } from "./types";

export { Key, Value };

/**
 * FDB transaction option flags passed to `begin({ transactionOptions: ... })`.
 *
 * All fields are optional and default to `false` / unset (option not applied).
 * See the [FDB transaction options documentation](https://apple.github.io/foundationdb/api-general.html#transaction-options)
 * for the effect of each flag.
 */
export interface TransactionOptions {
  /** Accept a potentially stale read version for lower GRV latency. */
  causalReadRisky?: boolean;
  /** Disable the read-your-writes cache; reduces memory for large read-only transactions. */
  readYourWritesDisable?: boolean;
  /** The next write will not add a write conflict range. */
  nextWriteNoWriteConflictRange?: boolean;
  /** Allow reads and writes to the FDB system keyspace. */
  accessSystemKeys?: boolean;
  /** Allow reads from the FDB system keyspace. */
  readSystemKeys?: boolean;
  /** Lower priority than normal; yields to interactive workloads. */
  priorityBatch?: boolean;
  /** Highest FDB priority; reserved for system operations. */
  prioritySystemImmediate?: boolean;
  /** Enable read-your-writes semantics for snapshot reads. */
  snapshotRywEnable?: boolean;
  /** Disable read-your-writes semantics for snapshot reads. */
  snapshotRywDisable?: boolean;
  /** Allow operations to be used during commit. */
  usedDuringCommitProtectionDisable?: boolean;
  /** Transaction is aware of FDB lock-aware operations. */
  lockAware?: boolean;
  /** Read operations are lock-aware. */
  readLockAware?: boolean;
  /** Transaction timeout in milliseconds (0 = disabled). */
  timeoutMs?: number;
  /** Maximum number of automatic retries. */
  retryLimit?: number;
  /** Maximum delay between retries in milliseconds. */
  maxRetryDelayMs?: number;
  /** Maximum transaction size in bytes. */
  sizeLimit?: number;
  /** Tags attached to the transaction for tracing and profiling. */
  tags?: string[];
}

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
    const pem = typeof opts.tlsCa === "string" ? Buffer.from(opts.tlsCa) : opts.tlsCa;
    return grpc.credentials.createSsl(pem);
  }
  return grpc.credentials.createInsecure();
}

function buildCallCredentials(opts: ConnectOptions): grpc.CallCredentials | undefined {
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
 * A single `FdbGatewayClient` instance manages one gRPC channel and can be
 * used concurrently from multiple async contexts. Call {@link close} when done
 * to release the underlying connection.
 *
 * ## Connecting
 *
 * ```ts
 * import { FdbGatewayClient, Key, Value } from "fdb-gateway-client";
 * import { readFileSync } from "fs";
 *
 * // Plaintext (development)
 * const client = FdbGatewayClient.connect("localhost:50051");
 *
 * // TLS (staging / production)
 * const client = FdbGatewayClient.connect("gateway.example.com:50051", {
 *   tlsCa: readFileSync("certs/ca.crt"),
 * });
 *
 * // TLS + JWT
 * const client = FdbGatewayClient.connect("gateway.example.com:50051", {
 *   tlsCa: readFileSync("certs/ca.crt"),
 *   token: "eyJ...",
 * });
 * ```
 *
 * ## Transactions
 *
 * ```ts
 * const tr = await client.begin();
 * await tr.set([[Key.pack("ns", "k"), new Value("hello")]]);
 * const [val] = await tr.get([Key.pack("ns", "k")]);
 * await tr.commit();
 * console.log(val?.toString()); // "hello"
 * ```
 *
 * ## Pipeline (single round-trip)
 *
 * ```ts
 * const results = await client
 *   .pipeline()
 *   .set([[Key.pack("ns", "k"), new Value("v")]])
 *   .get([Key.pack("ns", "k")])
 *   .execute();
 * // results[0] → { kind: "set" }
 * // results[1] → { kind: "get", values: [Value] }
 * // results[2] → { kind: "commit" }  ← implicit
 * ```
 */
export class FdbGatewayClient {
  private readonly stub: ProtoClient;

  private constructor(address: string, opts: ConnectOptions = {}) {
    let creds = buildCredentials(opts);
    const callCreds = buildCallCredentials(opts);
    if (callCreds) {
      creds = grpc.credentials.combineChannelCredentials(creds, callCreds);
    }
    const channelOpts: grpc.ChannelOptions = {
      "grpc.default_compression_algorithm": grpc.compressionAlgorithms.gzip,
    };
    this.stub = new ProtoClientConstructor(address, creds, channelOpts);
  }

  /**
   * Create a client for the gateway at `address`.
   *
   * This is synchronous — no network connection is made until the first RPC.
   *
   * @param address - Host and port, e.g. `"localhost:50051"`. Do **not**
   *   include a URI scheme; pass TLS options via `opts.tlsCa` instead.
   * @param opts - Optional {@link ConnectOptions} for TLS and JWT auth.
   */
  static connect(address: string, opts: ConnectOptions = {}): FdbGatewayClient {
    return new FdbGatewayClient(address, opts);
  }

  // ── Core RPCs ─────────────────────────────────────────────────────────────

  /**
   * Measure round-trip latency to the gateway.
   *
   * @returns Elapsed time in milliseconds from when the request was sent to
   *   when the response arrived.
   */
  ping(): Promise<number> {
    const sentAt = Date.now();
    return new Promise((resolve, reject) => {
      this.stub.ping(PingRequest.create({ sentAt: sentAt / 1000 }), (err, response) => {
        if (err) return reject(err);
        resolve(Date.now() - response.sentAt * 1000);
      });
    });
  }

  /**
   * Open a new server-side FDB transaction.
   *
   * The gateway allocates a UUID and holds the FDB transaction. Call
   * {@link Transaction.commit} or {@link Transaction.rollback} on the returned
   * object to end it.
   *
   * @param opts.prefix - Optional keyspace prefix. When provided, every key
   *   sent to the server is prepended with these bytes, and the prefix is
   *   stripped from every key returned. Application code works with
   *   prefix-relative keys throughout.
   *
   * @returns A `Promise` that resolves to a fresh {@link Transaction}.
   *
   * @example
   * ```ts
   * // Scoped to the "users" namespace
   * const tr = await client.begin({ prefix: Key.pack("users") });
   * await tr.set([[Key.pack(42, "name"), new Value("Alice")]]);
   * // key stored as ("users", 42, "name")
   * await tr.commit();
   * ```
   */
  begin(opts?: {
    prefix?: Key;
    tenant?: string;
    transactionOptions?: TransactionOptions;
  }): Promise<Transaction> {
    const protoOpts = opts?.transactionOptions
      ? ProtoTransactionOptions.create({
          causalReadRisky: opts.transactionOptions.causalReadRisky ?? false,
          readYourWritesDisable: opts.transactionOptions.readYourWritesDisable ?? false,
          nextWriteNoWriteConflictRange:
            opts.transactionOptions.nextWriteNoWriteConflictRange ?? false,
          accessSystemKeys: opts.transactionOptions.accessSystemKeys ?? false,
          readSystemKeys: opts.transactionOptions.readSystemKeys ?? false,
          priorityBatch: opts.transactionOptions.priorityBatch ?? false,
          prioritySystemImmediate: opts.transactionOptions.prioritySystemImmediate ?? false,
          snapshotRywEnable: opts.transactionOptions.snapshotRywEnable ?? false,
          snapshotRywDisable: opts.transactionOptions.snapshotRywDisable ?? false,
          usedDuringCommitProtectionDisable:
            opts.transactionOptions.usedDuringCommitProtectionDisable ?? false,
          lockAware: opts.transactionOptions.lockAware ?? false,
          readLockAware: opts.transactionOptions.readLockAware ?? false,
          timeoutMs: opts.transactionOptions.timeoutMs,
          retryLimit: opts.transactionOptions.retryLimit,
          maxRetryDelayMs: opts.transactionOptions.maxRetryDelayMs,
          sizeLimit: opts.transactionOptions.sizeLimit,
          tags: opts.transactionOptions.tags ?? [],
        })
      : undefined;

    return new Promise((resolve, reject) => {
      this.stub.beginTransaction(
        BeginTransactionRequest.create({ tenantName: opts?.tenant ?? "", options: protoOpts }),
        (err, response) => {
          if (err) return reject(err);
          resolve(new Transaction(this.stub, response.transactionId, opts?.prefix?.packed));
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
    let retries = 0;
    for (;;) {
      const tr = await this.begin();
      tr.conflictRetries = retries;
      try {
        return await fn(tr);
      } catch (err: unknown) {
        const grpcErr = err as grpc.ServiceError;
        if (grpcErr?.code === grpc.status.ABORTED) {
          await tr.rollback().catch(() => {}); // best-effort rollback
          retries++;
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

  /**
   * Resolve when the watched key changes in FDB.
   *
   * The gateway registers a watch on the key, commits a short-lived
   * transaction to activate it, then delivers a single event when the key is
   * set, cleared, or overwritten by any transaction. The returned `Promise`
   * resolves at that point.
   *
   * @param key - The key to watch (raw `Key` bytes, no prefix applied).
   * @param opts.tenant - Optional FDB tenant name.
   *
   * @example
   * ```ts
   * await client.watch(Key.pack("my-key"));
   * // key has changed — re-read it
   *
   * // Cancel by racing with a timeout
   * await Promise.race([
   *   client.watch(Key.pack("flag")),
   *   new Promise((_, reject) => setTimeout(() => reject(new Error("timeout")), 30_000)),
   * ]);
   * ```
   */
  watch(key: Key, opts?: { tenant?: string }): Promise<void> {
    return new Promise((resolve, reject) => {
      const stream = this.stub.watch(
        WatchRequest.create({
          key: ProtoKey.create({ packed: key.packed }),
          tenantName: opts?.tenant ?? "",
        }),
      );
      stream.on("data", () => resolve());
      stream.on("end", () => reject(new Error("watch closed without event")));
      stream.on("error", reject);
    });
  }

  /**
   * Close the underlying gRPC channel.
   *
   * After calling `close()` all subsequent RPCs will fail. Any in-flight
   * requests may complete or be cancelled depending on timing.
   */
  close(): void {
    this.stub.close();
  }
}
