use anyhow::Context;
use fdb_gateway_client::{Key, Value};

#[derive(Clone, Copy, Debug, PartialEq, clap::ValueEnum)]
pub enum Encoding {
    /// Bytes as lowercase hex (e.g. `deadbeef`). Default.
    Hex,
    /// Raw UTF-8 string passed through as-is.
    Utf8,
}

pub fn decode_key(s: &str, enc: Encoding) -> anyhow::Result<Key> {
    Ok(Key::from(decode_bytes(s, enc).context("invalid key")?))
}

pub fn decode_value(s: &str, enc: Encoding) -> anyhow::Result<Value> {
    Ok(Value::from(decode_bytes(s, enc).context("invalid value")?))
}

fn decode_bytes(s: &str, enc: Encoding) -> anyhow::Result<Vec<u8>> {
    match enc {
        Encoding::Hex => hex::decode(s).context("expected lowercase hex bytes"),
        Encoding::Utf8 => Ok(s.as_bytes().to_vec()),
    }
}

/// Encode bytes for display in the active encoding.
pub fn encode_key(k: &Key, enc: Encoding) -> String {
    encode_bytes(k.as_bytes(), enc)
}

/// Hex-encode bytes unconditionally (used for JSON output).
pub fn to_hex(b: &[u8]) -> String {
    hex::encode(b)
}

fn encode_bytes(b: &[u8], enc: Encoding) -> String {
    match enc {
        Encoding::Hex => hex::encode(b),
        Encoding::Utf8 => String::from_utf8_lossy(b).into_owned(),
    }
}

/// Best-effort UTF-8 display: printable ASCII stays as-is, everything else → `.`.
pub fn display_bytes(b: &[u8]) -> String {
    b.iter()
        .map(|&c| {
            if c.is_ascii_graphic() || c == b' ' {
                c as char
            } else {
                '.'
            }
        })
        .collect()
}
