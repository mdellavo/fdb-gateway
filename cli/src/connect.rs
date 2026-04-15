use anyhow::Context;
use fdb_gateway_client::AsyncFdbGatewayClient;

use crate::GlobalOpts;

pub async fn connect(opts: &GlobalOpts) -> anyhow::Result<AsyncFdbGatewayClient> {
    let client = match (&opts.tls_ca, &opts.tls_cert, &opts.tls_key) {
        (Some(ca), Some(cert), Some(key)) => {
            let ca_pem = tokio::fs::read(ca)
                .await
                .with_context(|| format!("read CA cert {}", ca.display()))?;
            let cert_pem = tokio::fs::read(cert)
                .await
                .with_context(|| format!("read client cert {}", cert.display()))?;
            let key_pem = tokio::fs::read(key)
                .await
                .with_context(|| format!("read client key {}", key.display()))?;
            AsyncFdbGatewayClient::connect_mtls(&opts.addr, &ca_pem, &cert_pem, &key_pem).await
        }
        (Some(ca), None, None) => {
            let pem = tokio::fs::read(ca)
                .await
                .with_context(|| format!("read CA cert {}", ca.display()))?;
            AsyncFdbGatewayClient::connect_tls(&opts.addr, &pem).await
        }
        _ => AsyncFdbGatewayClient::connect(&opts.addr).await,
    }
    .with_context(|| format!("connect to {}", opts.addr))?;

    Ok(match &opts.token {
        Some(t) => client.with_token(t),
        None => client,
    })
}
