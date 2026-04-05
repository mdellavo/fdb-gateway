//! Concurrent write benchmark for fdb-gateway.
//!
//! Each worker task loops for `--duration` seconds, writing batches of UUID
//! keys with random-byte values. Reports throughput and transaction latency
//! at the end.
//!
//! Usage:
//!   fdb-gateway-bench-write
//!   fdb-gateway-bench-write --workers 50 --duration 60 --batch-size 20
//!   fdb-gateway-bench-write --address http://myhost:50051 --workers 100

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::Parser;
use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value};
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Parser)]
#[command(
    name = "fdb-gateway-bench-write",
    about = "fdb-gateway concurrent write benchmark"
)]
struct Args {
    /// Gateway gRPC address
    #[arg(
        long,
        default_value = "http://localhost:50051",
        env = "FDB_GATEWAY_ADDR"
    )]
    address: String,

    /// Number of concurrent worker tasks
    #[arg(long, default_value_t = 10)]
    workers: usize,

    /// Benchmark duration in seconds
    #[arg(long, default_value_t = 30.0)]
    duration: f64,

    /// Key-value pairs per transaction
    #[arg(long, default_value_t = 10)]
    batch_size: usize,

    /// Value size in bytes
    #[arg(long, default_value_t = 1024)]
    value_size: usize,
}

#[derive(Default)]
struct WorkerResult {
    ops: u64,
    errors: u64,
    latencies: Vec<f64>, // seconds
}

async fn worker(
    client: AsyncFdbGatewayClient,
    deadline: Instant,
    batch_size: usize,
    value_size: usize,
    out: Arc<Mutex<WorkerResult>>,
) {
    let mut rng = StdRng::from_entropy();
    let mut local = WorkerResult::default();

    while Instant::now() < deadline {
        let entries: Vec<(Key, Value)> = (0..batch_size)
            .map(|_| {
                let mut buf = vec![0u8; value_size];
                rng.fill_bytes(&mut buf);
                (
                    Key::from(Uuid::new_v4().to_string().into_bytes()),
                    Value::from(buf),
                )
            })
            .collect();

        let t0 = Instant::now();
        let result = async {
            let mut tr = client.begin().await?;
            tr.set(&entries).await?;
            tr.commit().await
        }
        .await;

        match result {
            Ok(_) => {
                local.latencies.push(t0.elapsed().as_secs_f64());
                local.ops += batch_size as u64;
            }
            Err(_) => local.errors += 1,
        }
    }

    let mut out = out.lock().await;
    out.ops += local.ops;
    out.errors += local.errors;
    out.latencies.extend_from_slice(&local.latencies);
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    println!(
        "Starting benchmark: {} workers × {}s × batch={} × value={}B",
        args.workers, args.duration, args.batch_size, args.value_size
    );
    println!("Gateway: {}\n", args.address);

    let client = AsyncFdbGatewayClient::connect(&args.address).await?;
    let deadline = Instant::now() + Duration::from_secs_f64(args.duration);

    let results: Vec<Arc<Mutex<WorkerResult>>> = (0..args.workers)
        .map(|_| Arc::new(Mutex::new(WorkerResult::default())))
        .collect();

    let t_start = Instant::now();
    let mut handles = Vec::with_capacity(args.workers);
    for result in &results {
        handles.push(tokio::spawn(worker(
            client.clone(),
            deadline,
            args.batch_size,
            args.value_size,
            result.clone(),
        )));
    }
    for h in handles {
        h.await?;
    }
    let elapsed = t_start.elapsed().as_secs_f64();

    let mut total_ops: u64 = 0;
    let mut total_errors: u64 = 0;
    let mut all_latencies: Vec<f64> = Vec::new();
    for r in &results {
        let r = r.lock().await;
        total_ops += r.ops;
        total_errors += r.errors;
        all_latencies.extend_from_slice(&r.latencies);
    }
    let txn_count = all_latencies.len();
    let throughput = total_ops as f64 / elapsed;
    let txn_rate = txn_count as f64 / elapsed;

    println!("{:<16} {}", "Workers:", args.workers);
    println!("{:<16} {:.1} s", "Duration:", elapsed);
    println!("{:<16} {}", "Batch size:", args.batch_size);
    println!("{:<16} {} B", "Value size:", args.value_size);
    println!();
    println!("{:<16} {}", "Total writes:", format_int(total_ops));
    println!("{:<16} {:.0} writes/s", "Throughput:", throughput);
    println!(
        "{:<16} {} ({:.0} txn/s)",
        "Transactions:",
        format_int(txn_count as u64),
        txn_rate
    );

    if !all_latencies.is_empty() {
        all_latencies.sort_by(f64::total_cmp);
        let ms: Vec<f64> = all_latencies.iter().map(|v| v * 1000.0).collect();
        let mean = ms.iter().sum::<f64>() / ms.len() as f64;
        println!();
        println!("Txn latency (ms):");
        println!(
            "  {:<8} {:<8} {:<8} {:<8} {:<8}",
            "mean", "p50", "p95", "p99", "max"
        );
        println!(
            "  {:<8.1} {:<8.1} {:<8.1} {:<8.1} {:<8.1}",
            mean,
            percentile(&ms, 50.0),
            percentile(&ms, 95.0),
            percentile(&ms, 99.0),
            ms.last().copied().unwrap_or(0.0),
        );
    }

    println!();
    println!("Errors: {}", total_errors);

    Ok(())
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let k = (sorted.len() - 1) as f64 * p / 100.0;
    let lo = k as usize;
    let hi = (lo + 1).min(sorted.len() - 1);
    sorted[lo] + (sorted[hi] - sorted[lo]) * (k - lo as f64)
}

fn format_int(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::new();
    for (i, ch) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out.chars().rev().collect()
}
