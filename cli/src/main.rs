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

    /// Path to PEM CA certificate; enables TLS
    #[arg(long, env = "FDB_GATEWAY_CA", global = true)]
    pub tls_ca: Option<PathBuf>,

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
    /// Fetch one or more keys
    Get(GetArgs),
    /// Write one or more key=value pairs
    Set(SetArgs),
    /// Delete one or more keys
    Delete(DeleteArgs),
    /// Scan a key range [low, high)
    GetRange(GetRangeArgs),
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
    let client = connect::connect(&cli.global).await?;

    match cli.command {
        Command::Ping(args) => cmd_ping(&client, &cli.global, args).await,
        Command::Get(args) => cmd_get(&client, &cli.global, args).await,
        Command::Set(args) => cmd_set(&client, &cli.global, args).await,
        Command::Delete(args) => cmd_delete(&client, &cli.global, args).await,
        Command::GetRange(args) => cmd_get_range(&client, &cli.global, args).await,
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
