use fdb_gateway_client::{Key, Value};
use serde_json::json;

use crate::encoding::{display_bytes, encode_key, to_hex, Encoding};

#[derive(Clone, Copy, Debug, PartialEq, clap::ValueEnum)]
pub enum OutputFormat {
    Text,
    Json,
}

/// Print a single key/value result from `get` or `get-range`.
pub fn print_kv(key: &Key, value: Option<&Value>, enc: Encoding, fmt: OutputFormat) {
    match fmt {
        OutputFormat::Text => {
            let key_col = encode_key(key, enc);
            match value {
                Some(v) => {
                    let display = display_bytes(v.as_bytes());
                    let hex_col = to_hex(v.as_bytes());
                    println!("{key_col:<24}  {display:<32}  {hex_col}");
                }
                None => {
                    println!("{key_col:<24}  <not found>");
                }
            }
        }
        OutputFormat::Json => {
            let obj = json!({
                "key": to_hex(key.as_bytes()),
                "value": value.map(|v| to_hex(v.as_bytes())),
            });
            println!("{obj}");
        }
    }
}

/// Print the ping summary when more than one ping was sent.
pub fn print_ping_summary(sent: u64, received: u64, rtts: &[f64], fmt: OutputFormat) {
    let lost = sent - received;
    match fmt {
        OutputFormat::Text => {
            println!(
                "--- summary: {} sent, {} received, {} lost ---",
                sent, received, lost
            );
            if !rtts.is_empty() {
                let min = rtts.iter().cloned().fold(f64::INFINITY, f64::min);
                let max = rtts.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
                let avg = rtts.iter().sum::<f64>() / rtts.len() as f64;
                println!("rtt min/avg/max = {min:.2}/{avg:.2}/{max:.2} ms");
            }
        }
        OutputFormat::Json => {
            let (min, avg, max) = if rtts.is_empty() {
                (None, None, None)
            } else {
                let min = rtts.iter().cloned().fold(f64::INFINITY, f64::min);
                let max = rtts.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
                let avg = rtts.iter().sum::<f64>() / rtts.len() as f64;
                (Some(min), Some(avg), Some(max))
            };
            let obj = json!({
                "summary": {
                    "sent": sent,
                    "received": received,
                    "lost": lost,
                    "rtt_min_ms": min,
                    "rtt_avg_ms": avg,
                    "rtt_max_ms": max,
                }
            });
            println!("{obj}");
        }
    }
}
