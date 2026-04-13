import type { ServiceError } from "@grpc/grpc-js";
import type { FdbGatewayClient as ProtoClient } from "./generated/fdb_gateway";
import {
  ExecutePipelineRequest,
  Key as ProtoKey,
  KeyValue,
  MutationType as ProtoMutationType,
  PipelineCommand,
  PipelineClearRangeCommand,
  PipelineCommitCommand,
  PipelineDeleteCommand,
  PipelineGetCommand,
  PipelineGetRangeCommand,
  PipelineMutateCommand,
  PipelineSetCommand,
} from "./generated/fdb_gateway";
import { Key, Value, strinc } from "./types";

// ── Result types ─────────────────────────────────────────────────────────────

/** Result of a `get` pipeline command: values aligned with the requested keys. */
export interface PipelineGetResult {
  readonly kind: "get";
  /** Values in the same order as the keys; `null` = key not found. */
  readonly values: Array<Value | null>;
}

/** Result of a `getRange` pipeline command. */
export interface PipelineGetRangeResult {
  readonly kind: "getRange";
  readonly entries: Array<[Key, Value]>;
}

/** Result of a `set` command (no payload). */
export interface PipelineSetResult {
  readonly kind: "set";
}

/** Result of a `delete` command (no payload). */
export interface PipelineDeleteResult {
  readonly kind: "delete";
}

/** Result of a `clearRange` command (no payload). */
export interface PipelineClearRangeResult {
  readonly kind: "clearRange";
}

/** Result of any atomic mutation command (no payload). */
export interface PipelineMutateResult {
  readonly kind: "mutate";
}

/** Result of a `commit` command (explicit or implicit). */
export interface PipelineCommitResult {
  readonly kind: "commit";
  /** 10-byte committed versionstamp; `null` for read-only transactions. */
  readonly versionstamp: Buffer | null;
}

/** Union of all per-command pipeline results. */
export type PipelineResult =
  | PipelineGetResult
  | PipelineGetRangeResult
  | PipelineSetResult
  | PipelineDeleteResult
  | PipelineClearRangeResult
  | PipelineMutateResult
  | PipelineCommitResult;

// ── Builder ───────────────────────────────────────────────────────────────────

/**
 * Fluent builder for a pipeline transaction.
 *
 * Obtain via `FdbGatewayClient.pipeline()`.  Add commands, then call
 * `execute()` to send everything in a single `ExecutePipeline` RPC.
 *
 * The server commits implicitly after the last command unless you call
 * `.commit()` explicitly to place the commit at a specific position.
 *
 * @example
 * ```ts
 * const results = await client.pipeline()
 *   .set([[Key.pack("ns", "k1"), new Value("v1")]])
 *   .get([Key.pack("ns", "k1")])
 *   .execute();
 * // results[0] → PipelineSetResult   { kind: "set" }
 * // results[1] → PipelineGetResult   { kind: "get", values: [Value] }
 * // results[2] → PipelineCommitResult { kind: "commit" }  ← implicit
 * ```
 */
export class PipelineBuilder {
  private readonly commands: PipelineCommand[] = [];

  /** @internal */
  constructor(private readonly stub: ProtoClient) {}

  /** Add a `get` command: fetch the given keys. */
  get(keys: Key[], opts?: { snapshot?: boolean }): this {
    this.commands.push(
      PipelineCommand.create({
        get: PipelineGetCommand.create({
          keys: keys.map((k) => ProtoKey.create({ packed: k.packed })),
          snapshot: opts?.snapshot ?? false,
        }),
      }),
    );
    return this;
  }

  /** Add a `set` command: write key-value pairs. */
  set(entries: Array<[Key, Value]>): this {
    this.commands.push(
      PipelineCommand.create({
        set: PipelineSetCommand.create({
          entries: entries.map(([k, v]) =>
            KeyValue.create({
              key: ProtoKey.create({ packed: k.packed }),
              value: v.bytes,
            }),
          ),
        }),
      }),
    );
    return this;
  }

  /** Add a `delete` command: remove keys. */
  delete(keys: Key[]): this {
    this.commands.push(
      PipelineCommand.create({
        delete: PipelineDeleteCommand.create({
          keys: keys.map((k) => ProtoKey.create({ packed: k.packed })),
        }),
      }),
    );
    return this;
  }

  /**
   * Add a `getRange` command: collect all pairs in `[low, high)`.
   *
   * @param low - Inclusive lower bound.
   * @param high - Exclusive upper bound.
   * @param opts.limit - Maximum pairs to return (`0` = no limit).
   * @param opts.descending - Iterate from `high` toward `low` when `true`.
   */
  getRange(
    low: Key,
    high: Key,
    opts: { limit?: number; descending?: boolean; snapshot?: boolean } = {},
  ): this {
    this.commands.push(
      PipelineCommand.create({
        getRange: PipelineGetRangeCommand.create({
          low: ProtoKey.create({ packed: low.packed }),
          high: ProtoKey.create({ packed: high.packed }),
          limit: opts.limit ?? 0,
          descending: opts.descending ?? false,
          snapshot: opts.snapshot ?? false,
        }),
      }),
    );
    return this;
  }

  /**
   * Add a `clearRange` command: atomically delete all keys in `[low, high)`.
   *
   * @param low  - Inclusive lower bound.
   * @param high - Exclusive upper bound.
   */
  clearRange(low: Key, high: Key): this {
    this.commands.push(
      PipelineCommand.create({
        clearRange: PipelineClearRangeCommand.create({
          low: ProtoKey.create({ packed: low.packed }),
          high: ProtoKey.create({ packed: high.packed }),
        }),
      }),
    );
    return this;
  }

  /**
   * Add a `clearRange` command covering all keys with the given tuple prefix.
   *
   * Equivalent to `clearRange(prefix, strinc(prefix))`.
   */
  clearRangePrefix(prefix: Key): this {
    const lowBytes = prefix.packed;
    const highBytes = strinc(lowBytes);
    this.commands.push(
      PipelineCommand.create({
        clearRange: PipelineClearRangeCommand.create({
          low: ProtoKey.create({ packed: lowBytes }),
          high: ProtoKey.create({ packed: highBytes }),
        }),
      }),
    );
    return this;
  }

  // ── Atomic mutations ──────────────────────────────────────────────────────

  private mutateRaw(op: ProtoMutationType, key: Key, param: Buffer): this {
    this.commands.push(
      PipelineCommand.create({
        mutate: PipelineMutateCommand.create({
          mutationType: op,
          key: ProtoKey.create({ packed: key.packed }),
          param,
        }),
      }),
    );
    return this;
  }

  /** Add an `add` command: atomically add `delta` to the 8-byte LE integer at `key`. */
  add(key: Key, delta: bigint): this {
    const buf = Buffer.alloc(8);
    buf.writeBigInt64LE(delta);
    return this.mutateRaw(ProtoMutationType.ADD, key, buf);
  }

  /** Add a `bitAnd` command. */
  bitAnd(key: Key, mask: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.BIT_AND,
      key,
      mask instanceof Value ? mask.bytes : mask,
    );
  }

  /** Add a `bitOr` command. */
  bitOr(key: Key, operand: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.BIT_OR,
      key,
      operand instanceof Value ? operand.bytes : operand,
    );
  }

  /** Add a `bitXor` command. */
  bitXor(key: Key, operand: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.BIT_XOR,
      key,
      operand instanceof Value ? operand.bytes : operand,
    );
  }

  /** Add an `appendIfFits` command. */
  appendIfFits(key: Key, suffix: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.APPEND_IF_FITS,
      key,
      suffix instanceof Value ? suffix.bytes : suffix,
    );
  }

  /** Add an `atomicMax` command: set key to lex max of its value and `candidate`. */
  atomicMax(key: Key, candidate: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.MAX,
      key,
      candidate instanceof Value ? candidate.bytes : candidate,
    );
  }

  /** Add an `atomicMin` command: set key to lex min of its value and `candidate`. */
  atomicMin(key: Key, candidate: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.MIN,
      key,
      candidate instanceof Value ? candidate.bytes : candidate,
    );
  }

  /** Add a `byteMax` command. */
  byteMax(key: Key, candidate: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.BYTE_MAX,
      key,
      candidate instanceof Value ? candidate.bytes : candidate,
    );
  }

  /** Add a `byteMin` command. */
  byteMin(key: Key, candidate: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.BYTE_MIN,
      key,
      candidate instanceof Value ? candidate.bytes : candidate,
    );
  }

  /** Add a `compareAndClear` command: clear `key` if its value matches `expected`. */
  compareAndClear(key: Key, expected: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.COMPARE_AND_CLEAR,
      key,
      expected instanceof Value ? expected.bytes : expected,
    );
  }

  /** Add a `setVersionstampedKey` command. */
  setVersionstampedKey(key: Key, value: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.SET_VERSIONSTAMPED_KEY,
      key,
      value instanceof Value ? value.bytes : value,
    );
  }

  /** Add a `setVersionstampedValue` command. */
  setVersionstampedValue(key: Key, value: Buffer | Value): this {
    return this.mutateRaw(
      ProtoMutationType.SET_VERSIONSTAMPED_VALUE,
      key,
      value instanceof Value ? value.bytes : value,
    );
  }

  /**
   * Explicitly commit at this position in the pipeline.
   *
   * Optional — the server commits implicitly after all commands if omitted.
   */
  commit(): this {
    this.commands.push(
      PipelineCommand.create({
        commit: PipelineCommitCommand.create({}),
      }),
    );
    return this;
  }

  /** Execute the pipeline and return per-command results in order. */
  execute(): Promise<PipelineResult[]> {
    return new Promise((resolve, reject) => {
      this.stub.executePipeline(
        ExecutePipelineRequest.create({ commands: this.commands }),
        (err: ServiceError | null, response) => {
          if (err) {
            reject(err);
            return;
          }
          const results: PipelineResult[] = response.results.map((r): PipelineResult => {
            if (r.get !== undefined) {
              return {
                kind: "get" as const,
                values: r.get.results.map((kr) =>
                  kr.value !== undefined ? new Value(kr.value) : null,
                ),
              };
            }
            if (r.getRange !== undefined) {
              return {
                kind: "getRange" as const,
                entries: r.getRange.results.map(
                  (kv) =>
                    [new Key(kv.key?.packed ?? Buffer.alloc(0)), new Value(kv.value)] as [
                      Key,
                      Value,
                    ],
                ),
              };
            }
            if (r.set !== undefined) return { kind: "set" as const };
            if (r.delete !== undefined) return { kind: "delete" as const };
            if (r.clearRange !== undefined) return { kind: "clearRange" as const };
            if (r.mutate !== undefined) return { kind: "mutate" as const };
            if (r.commit !== undefined) {
              const vs = r.commit.versionstamp;
              return {
                kind: "commit" as const,
                versionstamp: vs && vs.length > 0 ? Buffer.from(vs) : null,
              };
            }
            throw new Error("Unknown pipeline result type");
          });
          resolve(results);
        },
      );
    });
  }
}
