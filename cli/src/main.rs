use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use clap::{ArgGroup, Parser, Subcommand};
use fdb_gateway_client::RangeOptions;
use futures::StreamExt;

mod connect;
mod encoding;
mod output;

use encoding::{decode_key, decode_value, encode_key, to_hex, Encoding};
use output::{print_kv, print_ping_summary, OutputFormat};

// ── Top-level CLI ─────────────────────────────────────────────────────────────

#[derive(Parser)]
#[command(
    name = "fdb-gateway-cli",
    about = "Command-line interface for fdb-gateway"
)]
struct Cli {
    #[command(flatten)]
    global: GlobalOpts,

    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Args, Clone)]
pub struct GlobalOpts {
    /// Gateway address
    #[arg(
        long,
        default_value = "http://localhost:50051",
        env = "FDB_GATEWAY_ADDR",
        global = true
    )]
    pub addr: String,

    /// Path to PEM CA certificate; enables TLS (or mTLS when --tls-cert and --tls-key are also set)
    #[arg(long, env = "FDB_GATEWAY_CA", global = true)]
    pub tls_ca: Option<PathBuf>,

    /// Path to PEM client certificate for mTLS; requires --tls-ca and --tls-key
    #[arg(
        long,
        env = "FDB_GATEWAY_CERT",
        requires = "tls_ca",
        requires = "tls_key",
        global = true
    )]
    pub tls_cert: Option<PathBuf>,

    /// Path to PEM client private key for mTLS; requires --tls-ca and --tls-cert
    #[arg(
        long,
        env = "FDB_GATEWAY_KEY",
        requires = "tls_ca",
        requires = "tls_cert",
        global = true
    )]
    pub tls_key: Option<PathBuf>,

    /// Bearer token for JWT authentication
    #[arg(long, env = "FDB_GATEWAY_TOKEN", global = true)]
    pub token: Option<String>,

    /// Output format
    #[arg(long, default_value = "text", value_enum, global = true)]
    pub output: OutputFormat,

    /// Key/value encoding used on the command line
    #[arg(long, default_value = "hex", value_enum, global = true)]
    pub encoding: Encoding,
}

#[derive(Subcommand)]
enum Command {
    /// Measure round-trip latency to the gateway
    Ping(PingArgs),
    /// Check gateway connectivity and FDB reachability (exits 1 if unhealthy)
    Status(StatusArgs),
    /// Fetch one or more keys
    Get(GetArgs),
    /// Write one or more key=value pairs
    Set(SetArgs),
    /// Delete one or more keys
    Delete(DeleteArgs),
    /// Scan a key range [low, high)  (alias: scan)
    #[command(alias = "scan")]
    GetRange(GetRangeArgs),
    /// Execute multiple commands in one transaction (one round-trip)
    Pipeline(PipelineArgs),
}

// ── Subcommand argument structs ───────────────────────────────────────────────

#[derive(clap::Args)]
#[command(group = ArgGroup::new("ping_mode").args(["count", "duration"]))]
struct PingArgs {
    /// Stop after N pings (default 1 without --duration)
    #[arg(long)]
    count: Option<u64>,

    /// Run for this duration then stop (e.g. 5s, 500ms, 1m30s)
    #[arg(long, value_parser = parse_duration)]
    duration: Option<Duration>,

    /// Delay between consecutive pings
    #[arg(long, default_value = "1s", value_parser = parse_duration)]
    interval: Duration,
}

#[derive(clap::Args)]
struct GetArgs {
    /// Keys to fetch (in the active --encoding)
    #[arg(required = true)]
    keys: Vec<String>,
}

#[derive(clap::Args)]
struct SetArgs {
    /// KEY=VALUE pairs (both sides in the active --encoding)
    #[arg(required = true, value_parser = parse_kv)]
    entries: Vec<(String, String)>,
}

#[derive(clap::Args)]
struct DeleteArgs {
    /// Keys to delete (in the active --encoding)
    #[arg(required = true)]
    keys: Vec<String>,
}

#[derive(clap::Args)]
struct GetRangeArgs {
    /// Start key (inclusive)
    #[arg(long, required = true)]
    low: String,

    /// End key (exclusive)
    #[arg(long, required = true)]
    high: String,

    /// Maximum total results (0 = no limit)
    #[arg(long, default_value = "0")]
    limit: i32,

    /// Iterate in descending order
    #[arg(long)]
    reverse: bool,

    /// Server-side page size hint (0 = server default)
    #[arg(long, default_value = "0")]
    page_size: i32,
}

#[derive(clap::Args)]
struct StatusArgs {
    // (no arguments — just check connectivity and exit 0/1)
}

#[derive(clap::Args)]
struct PipelineArgs {
    /// Ordered pipeline operations.
    ///
    /// Each operation is one of:
    ///   get KEY [KEY…]
    ///   set KEY=VALUE [KEY=VALUE…]
    ///   delete KEY [KEY…]
    ///   get-range LOW HIGH [--limit N] [--desc]
    ///   commit
    ///
    /// Example:
    ///   pipeline set 6b31=7631 get 6b31 commit
    #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
    ops: Vec<String>,
}

// ── Argument parsers ──────────────────────────────────────────────────────────

fn parse_duration(s: &str) -> Result<Duration, String> {
    humantime::parse_duration(s).map_err(|e| e.to_string())
}

fn parse_kv(s: &str) -> Result<(String, String), String> {
    let pos = s
        .find('=')
        .ok_or_else(|| format!("expected KEY=VALUE, got {s:?}"))?;
    Ok((s[..pos].to_string(), s[pos + 1..].to_string()))
}

// ── Entry point ───────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}

async fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();

    // status probes connectivity itself and must handle connection errors as
    // structured output rather than letting them bubble up as raw errors.
    if let Command::Status(args) = cli.command {
        return cmd_status(&cli.global, args).await;
    }

    let client = connect::connect(&cli.global).await?;

    match cli.command {
        Command::Status(_) => unreachable!(),
        Command::Ping(args) => cmd_ping(&client, &cli.global, args).await,
        Command::Get(args) => cmd_get(&client, &cli.global, args).await,
        Command::Set(args) => cmd_set(&client, &cli.global, args).await,
        Command::Delete(args) => cmd_delete(&client, &cli.global, args).await,
        Command::GetRange(args) => cmd_get_range(&client, &cli.global, args).await,
        Command::Pipeline(args) => cmd_pipeline(&client, &cli.global, args).await,
    }
}

// ── status ────────────────────────────────────────────────────────────────────

async fn cmd_status(global: &GlobalOpts, _args: StatusArgs) -> anyhow::Result<()> {
    // Step 1: connect
    let connect_result = connect::connect(global).await;

    let client = match connect_result {
        Ok(c) => c,
        Err(e) => {
            match global.output {
                OutputFormat::Text => {
                    eprintln!("gateway  UNREACHABLE  {e:#}");
                }
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::json!({
                            "gateway": "unreachable",
                            "fdb": "unknown",
                            "error": format!("{e:#}"),
                            "ok": false,
                        })
                    );
                }
            }
            std::process::exit(1);
        }
    };

    // Step 2: ping (exercises both the gateway and FDB round-trip)
    match client.ping().await {
        Ok(rtt) => {
            let ms = rtt.as_secs_f64() * 1000.0;
            match global.output {
                OutputFormat::Text => {
                    println!("gateway  ok  fdb  ok  rtt={ms:.2}ms");
                }
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::json!({
                            "gateway": "ok",
                            "fdb": "ok",
                            "rtt_ms": ms,
                            "ok": true,
                        })
                    );
                }
            }
            Ok(())
        }
        Err(e) => {
            match global.output {
                OutputFormat::Text => {
                    eprintln!("gateway  ok  fdb  ERROR  {e:#}");
                }
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::json!({
                            "gateway": "ok",
                            "fdb": "error",
                            "error": format!("{e:#}"),
                            "ok": false,
                        })
                    );
                }
            }
            std::process::exit(1);
        }
    }
}

// ── ping ──────────────────────────────────────────────────────────────────────

async fn cmd_ping(
    client: &fdb_gateway_client::AsyncFdbGatewayClient,
    global: &GlobalOpts,
    args: PingArgs,
) -> anyhow::Result<()> {
    let deadline = args.duration.map(|d| tokio::time::Instant::now() + d);
    let count = args
        .count
        .unwrap_or(if args.duration.is_some() { u64::MAX } else { 1 });

    let mut sent = 0u64;
    let mut received = 0u64;
    let mut rtts: Vec<f64> = Vec::new();
    let mut interval = tokio::time::interval(args.interval);
    // Don't burst on first tick
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    for seq in 1..=count {
        if let Some(dl) = deadline {
            if tokio::time::Instant::now() >= dl {
                break;
            }
        }

        interval.tick().await;

        sent += 1;
        match client.ping().await {
            Ok(rtt) => {
                received += 1;
                let ms = rtt.as_secs_f64() * 1000.0;
                rtts.push(ms);
                match global.output {
                    OutputFormat::Text => println!("pong  seq={seq}  {ms:.2}ms"),
                    OutputFormat::Json => {
                        println!("{}", serde_json::json!({"seq": seq, "rtt_ms": ms}));
                    }
                }
            }
            Err(e) => {
                eprintln!("seq={seq}  error: {e}");
            }
        }
    }

    if sent > 1 {
        print_ping_summary(sent, received, &rtts, global.output);
    }

    Ok(())
}

// ── get ───────────────────────────────────────────────────────────────────────

async fn cmd_get(
    client: &fdb_gateway_client::AsyncFdbGatewayClient,
    global: &GlobalOpts,
    args: GetArgs,
) -> anyhow::Result<()> {
    let keys: Vec<_> = args
        .keys
        .iter()
        .map(|s| decode_key(s, global.encoding))
        .collect::<anyhow::Result<_>>()?;

    let mut tr = client.begin().await.context("begin transaction")?;
    let results = tr.get(&keys).await.context("get")?;
    tr.commit().await.context("commit")?;

    for (key, value) in keys.iter().zip(results.iter()) {
        print_kv(key, value.as_ref(), global.encoding, global.output);
    }

    Ok(())
}

// ── set ───────────────────────────────────────────────────────────────────────

async fn cmd_set(
    client: &fdb_gateway_client::AsyncFdbGatewayClient,
    global: &GlobalOpts,
    args: SetArgs,
) -> anyhow::Result<()> {
    let entries: Vec<_> = args
        .entries
        .iter()
        .map(|(k, v)| {
            Ok((
                decode_key(k, global.encoding)?,
                decode_value(v, global.encoding)?,
            ))
        })
        .collect::<anyhow::Result<_>>()?;

    let n = entries.len();
    let mut tr = client.begin().await.context("begin transaction")?;
    tr.set(&entries).await.context("set")?;
    tr.commit().await.context("commit")?;

    match global.output {
        OutputFormat::Text => println!("ok  {n} key(s) written"),
        OutputFormat::Json => println!("{}", serde_json::json!({"ok": true, "written": n})),
    }

    Ok(())
}

// ── delete ────────────────────────────────────────────────────────────────────

async fn cmd_delete(
    client: &fdb_gateway_client::AsyncFdbGatewayClient,
    global: &GlobalOpts,
    args: DeleteArgs,
) -> anyhow::Result<()> {
    let keys: Vec<_> = args
        .keys
        .iter()
        .map(|s| decode_key(s, global.encoding))
        .collect::<anyhow::Result<_>>()?;

    let n = keys.len();
    let mut tr = client.begin().await.context("begin transaction")?;
    tr.delete(&keys).await.context("delete")?;
    tr.commit().await.context("commit")?;

    match global.output {
        OutputFormat::Text => println!("ok  {n} key(s) deleted"),
        OutputFormat::Json => println!("{}", serde_json::json!({"ok": true, "deleted": n})),
    }

    Ok(())
}

// ── get-range ─────────────────────────────────────────────────────────────────

async fn cmd_get_range(
    client: &fdb_gateway_client::AsyncFdbGatewayClient,
    global: &GlobalOpts,
    args: GetRangeArgs,
) -> anyhow::Result<()> {
    let low = decode_key(&args.low, global.encoding).context("invalid --low key")?;
    let high = decode_key(&args.high, global.encoding).context("invalid --high key")?;

    let opts = RangeOptions {
        limit: args.limit,
        descending: args.reverse,
        page_size: args.page_size,
        snapshot: false,
    };

    let mut tr = client.begin().await.context("begin transaction")?;
    let stream = tr.get_range(low, high, opts).await.context("get-range")?;

    futures::pin_mut!(stream);
    while let Some(item) = stream.next().await {
        let (key, value) = item.context("stream error")?;
        match global.output {
            OutputFormat::Text => {
                let key_col = encode_key(&key, global.encoding);
                let display = encoding::display_bytes(value.as_bytes());
                let hex_col = to_hex(value.as_bytes());
                println!("{key_col:<24}  {display:<32}  {hex_col}");
            }
            OutputFormat::Json => {
                println!(
                    "{}",
                    serde_json::json!({
                        "key": to_hex(key.as_bytes()),
                        "value": to_hex(value.as_bytes()),
                    })
                );
            }
        }
    }

    tr.commit().await.context("commit")?;

    Ok(())
}

// ── pipeline ──────────────────────────────────────────────────────────────────

/// A single parsed pipeline operation.
enum PipelineOp {
    Get(Vec<String>),
    Set(Vec<(String, String)>),
    Delete(Vec<String>),
    GetRange {
        low: String,
        high: String,
        limit: i32,
        descending: bool,
    },
    Commit,
}

fn is_op_keyword(s: &str) -> bool {
    matches!(s, "get" | "set" | "delete" | "get-range" | "commit")
}

fn parse_pipeline_ops(tokens: &[String]) -> anyhow::Result<Vec<PipelineOp>> {
    let mut ops = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        match tokens[i].as_str() {
            "get" => {
                i += 1;
                let mut keys = Vec::new();
                while i < tokens.len() && !is_op_keyword(&tokens[i]) {
                    keys.push(tokens[i].clone());
                    i += 1;
                }
                anyhow::ensure!(!keys.is_empty(), "get: requires at least one key");
                ops.push(PipelineOp::Get(keys));
            }
            "set" => {
                i += 1;
                let mut entries = Vec::new();
                while i < tokens.len() && !is_op_keyword(&tokens[i]) {
                    entries.push(parse_kv(&tokens[i]).map_err(|e| anyhow::anyhow!(e))?);
                    i += 1;
                }
                anyhow::ensure!(!entries.is_empty(), "set: requires at least one KEY=VALUE");
                ops.push(PipelineOp::Set(entries));
            }
            "delete" => {
                i += 1;
                let mut keys = Vec::new();
                while i < tokens.len() && !is_op_keyword(&tokens[i]) {
                    keys.push(tokens[i].clone());
                    i += 1;
                }
                anyhow::ensure!(!keys.is_empty(), "delete: requires at least one key");
                ops.push(PipelineOp::Delete(keys));
            }
            "get-range" => {
                i += 1;
                let low = tokens
                    .get(i)
                    .ok_or_else(|| anyhow::anyhow!("get-range: missing low key"))?
                    .clone();
                i += 1;
                let high = tokens
                    .get(i)
                    .ok_or_else(|| anyhow::anyhow!("get-range: missing high key"))?
                    .clone();
                i += 1;
                let mut limit = 0i32;
                let mut descending = false;
                while i < tokens.len() && tokens[i].starts_with("--") {
                    match tokens[i].as_str() {
                        "--limit" => {
                            i += 1;
                            limit = tokens
                                .get(i)
                                .ok_or_else(|| anyhow::anyhow!("--limit requires a value"))?
                                .parse()
                                .context("invalid --limit value")?;
                            i += 1;
                        }
                        "--desc" => {
                            descending = true;
                            i += 1;
                        }
                        other => anyhow::bail!("get-range: unknown flag {other:?}"),
                    }
                }
                ops.push(PipelineOp::GetRange {
                    low,
                    high,
                    limit,
                    descending,
                });
            }
            "commit" => {
                ops.push(PipelineOp::Commit);
                i += 1;
            }
            other => anyhow::bail!("unknown pipeline op: {other:?}"),
        }
    }
    Ok(ops)
}

async fn cmd_pipeline(
    client: &fdb_gateway_client::AsyncFdbGatewayClient,
    global: &GlobalOpts,
    args: PipelineArgs,
) -> anyhow::Result<()> {
    let ops = parse_pipeline_ops(&args.ops)?;

    // Build pipeline and collect decoded keys for get ops (for display).
    let mut builder = client.pipeline();
    // Parallel list: one entry per op, Some(keys) for Get ops, None for others.
    let mut get_key_lists: Vec<Option<Vec<fdb_gateway_client::Key>>> = Vec::new();

    for op in &ops {
        match op {
            PipelineOp::Get(keys) => {
                let decoded: Vec<_> = keys
                    .iter()
                    .map(|s| decode_key(s, global.encoding))
                    .collect::<anyhow::Result<_>>()?;
                get_key_lists.push(Some(decoded.clone()));
                builder = builder.get(&decoded);
            }
            PipelineOp::Set(entries) => {
                let decoded: Vec<_> = entries
                    .iter()
                    .map(|(k, v)| {
                        Ok((
                            decode_key(k, global.encoding)?,
                            decode_value(v, global.encoding)?,
                        ))
                    })
                    .collect::<anyhow::Result<_>>()?;
                get_key_lists.push(None);
                builder = builder.set(&decoded);
            }
            PipelineOp::Delete(keys) => {
                let decoded: Vec<_> = keys
                    .iter()
                    .map(|s| decode_key(s, global.encoding))
                    .collect::<anyhow::Result<_>>()?;
                get_key_lists.push(None);
                builder = builder.delete(&decoded);
            }
            PipelineOp::GetRange {
                low,
                high,
                limit,
                descending,
            } => {
                let lo = decode_key(low, global.encoding).context("invalid get-range low key")?;
                let hi = decode_key(high, global.encoding).context("invalid get-range high key")?;
                get_key_lists.push(None);
                builder = builder.get_range(
                    lo,
                    hi,
                    RangeOptions {
                        limit: *limit,
                        descending: *descending,
                        page_size: 0,
                        snapshot: false,
                    },
                );
            }
            PipelineOp::Commit => {
                get_key_lists.push(None);
                builder = builder.commit();
            }
        }
    }

    let results = builder.execute().await.context("execute pipeline")?;

    // results may have one extra implicit-commit entry at the end
    for (idx, result) in results.iter().enumerate() {
        use fdb_gateway_client::PipelineResult;
        match result {
            PipelineResult::Get(values) => {
                // Look up the decoded keys for this get result slot
                let keys = get_key_lists
                    .get(idx)
                    .and_then(|o| o.as_ref())
                    .map(|v| v.as_slice())
                    .unwrap_or(&[]);
                match global.output {
                    OutputFormat::Text => {
                        for (key, v) in keys.iter().zip(values.iter()) {
                            print_kv(key, v.as_ref(), global.encoding, global.output);
                        }
                    }
                    OutputFormat::Json => {
                        let entries: Vec<_> = keys
                            .iter()
                            .zip(values.iter())
                            .map(|(k, v)| {
                                serde_json::json!({
                                    "key": to_hex(k.as_bytes()),
                                    "value": v.as_ref().map(|val| to_hex(val.as_bytes())),
                                })
                            })
                            .collect();
                        println!(
                            "{}",
                            serde_json::json!({"index": idx, "op": "get", "results": entries})
                        );
                    }
                }
            }
            PipelineResult::Set => match global.output {
                OutputFormat::Text => println!("[{idx}] set: ok"),
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::json!({"index": idx, "op": "set", "ok": true})
                    )
                }
            },
            PipelineResult::Delete => match global.output {
                OutputFormat::Text => println!("[{idx}] delete: ok"),
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::json!({"index": idx, "op": "delete", "ok": true})
                    )
                }
            },
            PipelineResult::GetRange(kvs) => match global.output {
                OutputFormat::Text => {
                    for (key, value) in kvs {
                        let key_col = encode_key(key, global.encoding);
                        let display = encoding::display_bytes(value.as_bytes());
                        let hex_col = to_hex(value.as_bytes());
                        println!("{key_col:<24}  {display:<32}  {hex_col}");
                    }
                }
                OutputFormat::Json => {
                    let entries: Vec<_> = kvs
                        .iter()
                        .map(|(k, v)| {
                            serde_json::json!({
                                "key": to_hex(k.as_bytes()),
                                "value": to_hex(v.as_bytes()),
                            })
                        })
                        .collect();
                    println!(
                        "{}",
                        serde_json::json!({"index": idx, "op": "get-range", "results": entries})
                    );
                }
            },
            PipelineResult::ClearRange => match global.output {
                OutputFormat::Text => println!("[{idx}] clear-range: ok"),
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::json!({"index": idx, "op": "clear-range", "ok": true})
                    )
                }
            },
            PipelineResult::Mutate => match global.output {
                OutputFormat::Text => println!("[{idx}] mutate: ok"),
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::json!({"index": idx, "op": "mutate", "ok": true})
                    )
                }
            },
            PipelineResult::Commit(vs) => match global.output {
                OutputFormat::Text => {
                    let vs_str = vs
                        .as_ref()
                        .map(|b| {
                            b.iter()
                                .map(|byte| format!("{byte:02x}"))
                                .collect::<String>()
                        })
                        .unwrap_or_default();
                    println!("[{idx}] commit: ok  versionstamp={vs_str}");
                }
                OutputFormat::Json => {
                    let vs_hex = vs.as_ref().map(|b| {
                        b.iter()
                            .map(|byte| format!("{byte:02x}"))
                            .collect::<String>()
                    });
                    println!(
                        "{}",
                        serde_json::json!({"index": idx, "op": "commit", "ok": true, "versionstamp": vs_hex})
                    )
                }
            },
        }
    }

    Ok(())
}
