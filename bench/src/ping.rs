//! Concurrent ping benchmark for fdb-gateway.
//!
//! Each worker task loops for `--duration` seconds, sending Ping RPCs as fast
//! as possible. Reports round-trip latency stats and throughput at the end.
//!
//! Usage:
//!   fdb-gateway-bench-ping
//!   fdb-gateway-bench-ping --workers 20 --duration 30
//!   fdb-gateway-bench-ping --address http://myhost:50051 --workers 50

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::Parser;
use fdb_gateway_client::AsyncFdbGatewayClient;
use tokio::sync::Mutex;

#[derive(Parser)]
#[command(
    name = "fdb-gateway-bench-ping",
    about = "fdb-gateway concurrent ping benchmark"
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
}

#[derive(Default)]
struct WorkerResult {
    ops: u64,
    errors: u64,
    latencies: Vec<f64>, // seconds
}

async fn worker(client: AsyncFdbGatewayClient, deadline: Instant, out: Arc<Mutex<WorkerResult>>) {
    let mut local = WorkerResult::default();

    while Instant::now() < deadline {
        match client.ping().await {
            Ok(rtt) => {
                local.latencies.push(rtt.as_secs_f64());
                local.ops += 1;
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
        "Starting ping benchmark: {} workers × {}s",
        args.workers, args.duration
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
            result.clone(),
        )));
    }
    for h in handles {
        h.await?;
    }
    let elapsed = t_start.elapsed().as_secs_f64();

    // Collect results
    let mut total_ops: u64 = 0;
    let mut total_errors: u64 = 0;
    let mut all_latencies: Vec<f64> = Vec::new();
    for r in &results {
        let r = r.lock().await;
        total_ops += r.ops;
        total_errors += r.errors;
        all_latencies.extend_from_slice(&r.latencies);
    }
    let throughput = total_ops as f64 / elapsed;

    println!("{:<16} {}", "Workers:", args.workers);
    println!("{:<16} {:.1} s", "Duration:", elapsed);
    println!();
    println!("{:<16} {}", "Total pings:", format_int(total_ops));
    println!("{:<16} {:.0} pings/s", "Throughput:", throughput);

    if !all_latencies.is_empty() {
        all_latencies.sort_by(f64::total_cmp);
        let ms: Vec<f64> = all_latencies.iter().map(|v| v * 1000.0).collect();
        let mean = ms.iter().sum::<f64>() / ms.len() as f64;
        println!();
        println!("RTT latency (ms):");
        println!(
            "  {:<8} {:<8} {:<8} {:<8} {:<8}",
            "mean", "p50", "p95", "p99", "max"
        );
        println!(
            "  {:<8.3} {:<8.3} {:<8.3} {:<8.3} {:<8.3}",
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
    let mut result = String::new();
    for (i, ch) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            result.push(',');
        }
        result.push(ch);
    }
    result.chars().rev().collect()
}
