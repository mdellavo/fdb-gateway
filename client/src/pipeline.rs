use bytes::Bytes;

use crate::error::Result;
use crate::interceptor::Stub;
use crate::proto::{
    self, pipeline_command_result::Result as ProtoResult, ExecutePipelineRequest, KeyValue,
    MutationType as ProtoMutationType, PipelineClearRangeCommand, PipelineCommand,
    PipelineCommitCommand, PipelineDeleteCommand, PipelineGetCommand, PipelineGetRangeCommand,
    PipelineMutateCommand, PipelineSetCommand,
};
use crate::types::{strinc, Key, RangeOptions, Value};

/// The result of a single pipeline command, in the same order as the request.
#[derive(Debug)]
pub enum PipelineResult {
    /// Result of a `get` command: values in the same order as the requested keys.
    Get(Vec<Option<Value>>),
    /// Result of a `set` command (no payload).
    Set,
    /// Result of a `delete` command (no payload).
    Delete,
    /// Result of a `get_range` command: all matching key-value pairs.
    GetRange(Vec<(Key, Value)>),
    /// Result of a `clear_range` command (no payload).
    ClearRange,
    /// Result of any atomic mutation command (no payload).
    Mutate,
    /// The transaction was committed (explicit or implicit).
    /// The 10-byte versionstamp is `Some` for any write transaction; `None` for read-only.
    Commit(Option<bytes::Bytes>),
}

/// Builder for a pipeline transaction.
///
/// Construct via [`crate::AsyncFdbGatewayClient::pipeline`] or
/// [`crate::FdbGatewayClient::pipeline`], add commands, then call
/// [`execute`](PipelineBuilder::execute).
///
/// The server executes all commands sequentially in a single FDB transaction
/// and commits after the last command (or at an explicit `.commit()` position
/// if one is added). The result vector is aligned with the command list.
///
/// # Example
///
/// ```no_run
/// # async fn example(client: fdb_gateway_client::AsyncFdbGatewayClient) -> fdb_gateway_client::Result<()> {
/// use fdb_gateway_client::{Key, Value, RangeOptions};
///
/// let results = client
///     .pipeline()
///     .set(&[(Key::from("k1"), Value::from("v1"))])
///     .get(&[Key::from("k1")])
///     .execute()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct PipelineBuilder {
    pub(crate) stub: Stub,
    pub(crate) commands: Vec<PipelineCommand>,
    pub(crate) tenant_name: String,
}

impl PipelineBuilder {
    pub(crate) fn new(stub: Stub) -> Self {
        Self {
            stub,
            commands: Vec::new(),
            tenant_name: String::new(),
        }
    }

    pub(crate) fn new_with_tenant(stub: Stub, tenant_name: impl Into<String>) -> Self {
        Self {
            stub,
            commands: Vec::new(),
            tenant_name: tenant_name.into(),
        }
    }

    /// Add a `get` command: fetch the given keys.
    pub fn get(self, keys: &[Key]) -> Self {
        self.get_inner(keys, false)
    }

    /// Add a snapshot `get` command: fetch keys without conflict tracking.
    pub fn get_snapshot(self, keys: &[Key]) -> Self {
        self.get_inner(keys, true)
    }

    fn get_inner(mut self, keys: &[Key], snapshot: bool) -> Self {
        self.commands.push(PipelineCommand {
            command: Some(proto::pipeline_command::Command::Get(PipelineGetCommand {
                keys: keys
                    .iter()
                    .map(|k| proto::Key {
                        packed: k.0.to_vec(),
                    })
                    .collect(),
                snapshot,
            })),
        });
        self
    }

    /// Add a `set` command: write the given key-value pairs.
    pub fn set(mut self, entries: &[(Key, Value)]) -> Self {
        self.commands.push(PipelineCommand {
            command: Some(proto::pipeline_command::Command::Set(PipelineSetCommand {
                entries: entries
                    .iter()
                    .map(|(k, v)| KeyValue {
                        key: Some(proto::Key {
                            packed: k.0.to_vec(),
                        }),
                        value: v.0.to_vec(),
                    })
                    .collect(),
            })),
        });
        self
    }

    /// Add a `delete` command: remove the given keys.
    pub fn delete(mut self, keys: &[Key]) -> Self {
        self.commands.push(PipelineCommand {
            command: Some(proto::pipeline_command::Command::Delete(
                PipelineDeleteCommand {
                    keys: keys
                        .iter()
                        .map(|k| proto::Key {
                            packed: k.0.to_vec(),
                        })
                        .collect(),
                },
            )),
        });
        self
    }

    /// Add a `get_range` command: collect all key-value pairs in `[low, high)`.
    ///
    /// Set `opts.snapshot = true` for a snapshot read (no conflict tracking).
    pub fn get_range(mut self, low: Key, high: Key, opts: RangeOptions) -> Self {
        self.commands.push(PipelineCommand {
            command: Some(proto::pipeline_command::Command::GetRange(
                PipelineGetRangeCommand {
                    low: Some(proto::Key {
                        packed: low.0.to_vec(),
                    }),
                    high: Some(proto::Key {
                        packed: high.0.to_vec(),
                    }),
                    limit: opts.limit,
                    descending: opts.descending,
                    snapshot: opts.snapshot,
                },
            )),
        });
        self
    }

    /// Add a `clear_range` command: atomically delete all keys in `[low, high)`.
    pub fn clear_range(mut self, low: Key, high: Key) -> Self {
        self.commands.push(PipelineCommand {
            command: Some(proto::pipeline_command::Command::ClearRange(
                PipelineClearRangeCommand {
                    low: Some(proto::Key {
                        packed: low.0.to_vec(),
                    }),
                    high: Some(proto::Key {
                        packed: high.0.to_vec(),
                    }),
                },
            )),
        });
        self
    }

    /// Add a `clear_range` command covering all keys with the given prefix.
    ///
    /// Equivalent to `clear_range(prefix, strinc(prefix))`.
    ///
    /// # Panics
    ///
    /// Panics if every byte of the prefix is `0xFF`.
    pub fn clear_range_prefix(mut self, prefix: Key) -> Self {
        let low_bytes = prefix.0.to_vec();
        let high_bytes = strinc(&low_bytes).expect("prefix must not be all 0xFF bytes");
        self.commands.push(PipelineCommand {
            command: Some(proto::pipeline_command::Command::ClearRange(
                PipelineClearRangeCommand {
                    low: Some(proto::Key { packed: low_bytes }),
                    high: Some(proto::Key { packed: high_bytes }),
                },
            )),
        });
        self
    }

    // ── Atomic mutations ──────────────────────────────────────────────────────

    fn mutate_raw(mut self, op: ProtoMutationType, key: Key, param: Vec<u8>) -> Self {
        self.commands.push(PipelineCommand {
            command: Some(proto::pipeline_command::Command::Mutate(
                PipelineMutateCommand {
                    mutation_type: op as i32,
                    key: Some(proto::Key {
                        packed: key.0.to_vec(),
                    }),
                    param,
                },
            )),
        });
        self
    }

    /// Add an `add` command: atomically add `delta` to the 8-byte LE integer at `key`.
    pub fn add(self, key: Key, delta: i64) -> Self {
        self.mutate_raw(ProtoMutationType::Add, key, delta.to_le_bytes().to_vec())
    }

    /// Add a `bit_and` command.
    pub fn bit_and(self, key: Key, mask: Value) -> Self {
        self.mutate_raw(ProtoMutationType::BitAnd, key, mask.0.to_vec())
    }

    /// Add a `bit_or` command.
    pub fn bit_or(self, key: Key, operand: Value) -> Self {
        self.mutate_raw(ProtoMutationType::BitOr, key, operand.0.to_vec())
    }

    /// Add a `bit_xor` command.
    pub fn bit_xor(self, key: Key, operand: Value) -> Self {
        self.mutate_raw(ProtoMutationType::BitXor, key, operand.0.to_vec())
    }

    /// Add an `append_if_fits` command.
    pub fn append_if_fits(self, key: Key, suffix: Value) -> Self {
        self.mutate_raw(ProtoMutationType::AppendIfFits, key, suffix.0.to_vec())
    }

    /// Add an `atomic_max` command: set key to lex max of current value and `candidate`.
    pub fn atomic_max(self, key: Key, candidate: Value) -> Self {
        self.mutate_raw(ProtoMutationType::Max, key, candidate.0.to_vec())
    }

    /// Add an `atomic_min` command: set key to lex min of current value and `candidate`.
    pub fn atomic_min(self, key: Key, candidate: Value) -> Self {
        self.mutate_raw(ProtoMutationType::Min, key, candidate.0.to_vec())
    }

    /// Add a `byte_max` command.
    pub fn byte_max(self, key: Key, candidate: Value) -> Self {
        self.mutate_raw(ProtoMutationType::ByteMax, key, candidate.0.to_vec())
    }

    /// Add a `byte_min` command.
    pub fn byte_min(self, key: Key, candidate: Value) -> Self {
        self.mutate_raw(ProtoMutationType::ByteMin, key, candidate.0.to_vec())
    }

    /// Add a `compare_and_clear` command: clear `key` if its value equals `expected`.
    pub fn compare_and_clear(self, key: Key, expected: Value) -> Self {
        self.mutate_raw(ProtoMutationType::CompareAndClear, key, expected.0.to_vec())
    }

    /// Add a `set_versionstamped_key` command.
    pub fn set_versionstamped_key(self, key: Key, value: Value) -> Self {
        self.mutate_raw(
            ProtoMutationType::SetVersionstampedKey,
            key,
            value.0.to_vec(),
        )
    }

    /// Add a `set_versionstamped_value` command.
    pub fn set_versionstamped_value(self, key: Key, value: Value) -> Self {
        self.mutate_raw(
            ProtoMutationType::SetVersionstampedValue,
            key,
            value.0.to_vec(),
        )
    }

    /// Explicitly place a commit at this position in the pipeline.
    ///
    /// This is optional — if omitted the server commits implicitly after the
    /// last command. Use this to commit mid-pipeline (commands after the commit
    /// are not executed).
    pub fn commit(mut self) -> Self {
        self.commands.push(PipelineCommand {
            command: Some(proto::pipeline_command::Command::Commit(
                PipelineCommitCommand {},
            )),
        });
        self
    }

    /// Send the pipeline to the server and return per-command results.
    pub async fn execute(mut self) -> Result<Vec<PipelineResult>> {
        let resp = self
            .stub
            .execute_pipeline(ExecutePipelineRequest {
                commands: self.commands,
                tenant_name: self.tenant_name,
            })
            .await?
            .into_inner();

        resp.results
            .into_iter()
            .map(|r| match r.result {
                Some(ProtoResult::Get(g)) => Ok(PipelineResult::Get(
                    g.results
                        .into_iter()
                        .map(|kr| kr.value.map(|v| Value(Bytes::from(v))))
                        .collect(),
                )),
                Some(ProtoResult::Set(_)) => Ok(PipelineResult::Set),
                Some(ProtoResult::Delete(_)) => Ok(PipelineResult::Delete),
                Some(ProtoResult::GetRange(r)) => Ok(PipelineResult::GetRange(
                    r.results
                        .into_iter()
                        .map(|kv| {
                            let key =
                                Key(Bytes::from(kv.key.map(|k| k.packed).unwrap_or_default()));
                            let val = Value(Bytes::from(kv.value));
                            (key, val)
                        })
                        .collect(),
                )),
                Some(ProtoResult::ClearRange(_)) => Ok(PipelineResult::ClearRange),
                Some(ProtoResult::Mutate(_)) => Ok(PipelineResult::Mutate),
                Some(ProtoResult::Commit(c)) => {
                    Ok(PipelineResult::Commit(if c.versionstamp.is_empty() {
                        None
                    } else {
                        Some(bytes::Bytes::from(c.versionstamp))
                    }))
                }
                None => Err(crate::error::Error::Status(tonic::Status::internal(
                    "pipeline result has no content",
                ))),
            })
            .collect()
    }
}
