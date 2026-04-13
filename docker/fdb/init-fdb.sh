#!/bin/bash
set -e

echo "Waiting for FDB server..."
for i in $(seq 1 30); do
    fdbcli --exec "status minimal" 2>/dev/null && break
    echo "  attempt $i/30..."
    sleep 1
done

echo "Configuring FDB cluster..."
fdbcli --exec "configure new single ssd" 2>/dev/null || echo "Already configured"
echo "Enabling tenant mode..."
fdbcli --exec "configure tenant_mode=optional_experimental" 2>/dev/null || echo "Tenant mode already set"
echo "FDB cluster ready."
