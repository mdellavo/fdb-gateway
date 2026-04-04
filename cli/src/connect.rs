use anyhow::Context;
use fdb_gateway_client::AsyncFdbGatewayClient;

use crate::GlobalOpts;

pub async fn connect(opts: &GlobalOpts) -> anyhow::Result<AsyncFdbGatewayClient> {
    let client = match &opts.tls_ca {
        Some(path) => {
            let pem = tokio::fs::read(path)
                .await
                .with_context(|| format!("read CA cert {}", path.display()))?;
            AsyncFdbGatewayClient::connect_tls(&opts.addr, &pem).await
        }
        None => AsyncFdbGatewayClient::connect(&opts.addr).await,
    }
    .with_context(|| format!("connect to {}", opts.addr))?;

    Ok(match &opts.token {
        Some(t) => client.with_token(t),
        None => client,
    })
}
