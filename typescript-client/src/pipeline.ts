import type { ServiceError } from "@grpc/grpc-js";
import type { FdbGatewayClient as ProtoClient } from "./generated/fdb_gateway";
import {
  ExecutePipelineRequest,
  Key as ProtoKey,
  KeyValue,
  PipelineCommand,
  PipelineClearRangeCommand,
  PipelineCommitCommand,
  PipelineDeleteCommand,
  PipelineGetCommand,
  PipelineGetRangeCommand,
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

/** Result of a `commit` command (explicit or implicit). */
export interface PipelineCommitResult {
  readonly kind: "commit";
}

/** Union of all per-command pipeline results. */
export type PipelineResult =
  | PipelineGetResult
  | PipelineGetRangeResult
  | PipelineSetResult
  | PipelineDeleteResult
  | PipelineClearRangeResult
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
          const results: PipelineResult[] = response.results.map((r) => {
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
            if (r.commit !== undefined) return { kind: "commit" as const };
            throw new Error("Unknown pipeline result type");
          });
          resolve(results);
        },
      );
    });
  }
}
