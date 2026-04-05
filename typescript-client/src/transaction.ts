import type { ClientReadableStream } from "@grpc/grpc-js";
import type {
  FdbGatewayClient as ProtoClient,
  GetRangePage,
} from "./generated/fdb_gateway";
import {
  CommitRequest,
  DeleteRequest,
  GetRangeRequest,
  GetRequest,
  Key as ProtoKey,
  KeyValue,
  RollbackRequest,
  SetRequest,
} from "./generated/fdb_gateway";
import { Key, Value } from "./types";

/**
 * A handle to a server-side FDB transaction.
 *
 * Obtain via `FdbGatewayClient.begin()`.  Use `commit()` or `rollback()` to
 * end the transaction, or use the client's `transactional()` helper which
 * handles retry on conflict automatically.
 *
 * @example
 * ```ts
 * const tr = await client.begin();
 * await tr.set([[Key.pack("ns", "k"), new Value("hello")]]);
 * await tr.commit();
 * ```
 */
export class Transaction {
  private finished = false;

  /** @internal */
  constructor(
    private readonly stub: ProtoClient,
    readonly id: string,
  ) {}

  private check(): Error | null {
    if (this.finished) {
      return new Error("Transaction is already committed or rolled back");
    }
    return null;
  }

  // ── Data operations ──────────────────────────────────────────────────────

  /**
   * Fetch multiple keys in one round-trip.
   *
   * Returns an array aligned with `keys`: `null` means the key was not found.
   */
  get(keys: Key[]): Promise<Array<Value | null>> {
    const err = this.check();
    if (err) return Promise.reject(err);
    return new Promise((resolve, reject) => {
      this.stub.get(
        GetRequest.create({
          transactionId: this.id,
          keys: keys.map((k) => ProtoKey.create({ packed: k.packed })),
        }),
        (err, response) => {
          if (err) return reject(err);
          resolve(
            response.results.map((r) =>
              r.value !== undefined ? new Value(r.value) : null,
            ),
          );
        },
      );
    });
  }

  /** Write multiple key-value pairs within this transaction. */
  set(entries: Array<[Key, Value]>): Promise<void> {
    const err = this.check();
    if (err) return Promise.reject(err);
    return new Promise((resolve, reject) => {
      this.stub.set(
        SetRequest.create({
          transactionId: this.id,
          entries: entries.map(([k, v]) =>
            KeyValue.create({
              key: ProtoKey.create({ packed: k.packed }),
              value: v.bytes,
            }),
          ),
        }),
        (err) => {
          if (err) return reject(err);
          resolve();
        },
      );
    });
  }

  /** Delete multiple keys within this transaction. */
  delete(keys: Key[]): Promise<void> {
    const err = this.check();
    if (err) return Promise.reject(err);
    return new Promise((resolve, reject) => {
      this.stub.delete(
        DeleteRequest.create({
          transactionId: this.id,
          keys: keys.map((k) => ProtoKey.create({ packed: k.packed })),
        }),
        (err) => {
          if (err) return reject(err);
          resolve();
        },
      );
    });
  }

  /**
   * Stream key-value pairs in `[low, high)`.
   *
   * Returns an `AsyncIterable` that transparently flattens server pages.
   *
   * @example
   * ```ts
   * for await (const [key, value] of tr.getRange(low, high)) {
   *   console.log(key.unpack(), value.toString());
   * }
   * ```
   */
  getRange(
    low: Key,
    high: Key,
    opts: { limit?: number; descending?: boolean; pageSize?: number } = {},
  ): AsyncIterable<[Key, Value]> {
    const checkErr = this.check();
    if (checkErr) {
      const e = checkErr;
      return { [Symbol.asyncIterator]: () => ({ next: () => Promise.reject(e) }) };
    }
    const stub = this.stub;
    const id = this.id;

    return {
      [Symbol.asyncIterator](): AsyncIterator<[Key, Value]> {
        const stream: ClientReadableStream<GetRangePage> = stub.getRange(
          GetRangeRequest.create({
            transactionId: id,
            low: ProtoKey.create({ packed: low.packed }),
            high: ProtoKey.create({ packed: high.packed }),
            limit: opts.limit ?? 0,
            descending: opts.descending ?? false,
            pageSize: opts.pageSize ?? 0,
          }),
        );

        const buffer: Array<[Key, Value]> = [];
        let done = false;
        let error: Error | null = null;
        let notify: (() => void) | null = null;

        const wake = (): void => {
          notify?.();
          notify = null;
        };

        stream.on("data", (page: GetRangePage) => {
          for (const kv of page.results) {
            buffer.push([
              new Key(kv.key?.packed ?? Buffer.alloc(0)),
              new Value(kv.value),
            ]);
          }
          wake();
        });
        stream.on("end", () => {
          done = true;
          wake();
        });
        stream.on("error", (err: Error) => {
          error = err;
          wake();
        });

        return {
          async next(): Promise<IteratorResult<[Key, Value]>> {
            for (;;) {
              if (buffer.length > 0) {
                return { value: buffer.shift()!, done: false };
              }
              if (error) throw error;
              if (done) return { value: undefined as never, done: true };
              await new Promise<void>((r) => {
                notify = r;
              });
            }
          },
        };
      },
    };
  }

  // ── Lifecycle ────────────────────────────────────────────────────────────

  /** Commit the transaction. */
  commit(): Promise<void> {
    const err = this.check();
    if (err) return Promise.reject(err);
    this.finished = true;
    return new Promise((resolve, reject) => {
      this.stub.commit(
        CommitRequest.create({ transactionId: this.id }),
        (err) => {
          if (err) return reject(err);
          resolve();
        },
      );
    });
  }

  /** Roll back the transaction. Safe to call if already committed. */
  rollback(): Promise<void> {
    if (this.finished) return Promise.resolve();
    this.finished = true;
    return new Promise((resolve, reject) => {
      this.stub.rollback(
        RollbackRequest.create({ transactionId: this.id }),
        (err) => {
          if (err) return reject(err);
          resolve();
        },
      );
    });
  }
}
