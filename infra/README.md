# Infrastructure (AWS EKS)

The `infra/` directory contains a Terraform module that provisions the full fdb-gateway stack on AWS EKS: VPC, EKS cluster (r7i.2xlarge nodes), ECR repositories, FoundationDB via the Kubernetes operator, and Prometheus + Grafana via kube-prometheus-stack.

## Prerequisites

- [Terraform](https://developer.hashicorp.com/terraform/install) >= 1.9
- [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) configured with credentials (`aws configure` or environment variables)
- [kubectl](https://kubernetes.io/docs/tasks/tools/)
- [Docker](https://docs.docker.com/get-docker/) (for building and pushing images)

## Phase 1 — Create ECR repositories

ECR repositories must exist before you can push images. Apply only the ECR resources first, using placeholder image values (not consumed in this phase):

```bash
cd infra
terraform init
terraform apply \
  -target=aws_ecr_repository.gateway \
  -target=aws_ecr_repository.status_exporter \
  -var="gateway_image=placeholder" \
  -var="status_exporter_image=placeholder" \
  -var="grafana_admin_password=placeholder"
```

Capture the repository URLs:

```bash
export ECR_GATEWAY=$(terraform output -raw ecr_gateway_url)
export ECR_STATUS=$(terraform output -raw ecr_status_exporter_url)
export AWS_REGION=$(terraform output -raw aws_region)
```

## Phase 2 — Build and push images

```bash
cd ..   # back to repo root

# Authenticate Docker to ECR
aws ecr get-login-password --region $AWS_REGION \
  | docker login --username AWS --password-stdin \
    "$(echo $ECR_GATEWAY | cut -d/ -f1)"

# Build and push fdb-gateway
docker build -f docker/gateway/Dockerfile -t "$ECR_GATEWAY:latest" .
docker push "$ECR_GATEWAY:latest"

# Build and push fdb-status-exporter
docker build -f docker/status-exporter/Dockerfile -t "$ECR_STATUS:latest" .
docker push "$ECR_STATUS:latest"
```

## Phase 3 — Full apply

```bash
cd infra
terraform apply \
  -var="gateway_image=${ECR_GATEWAY}:latest" \
  -var="status_exporter_image=${ECR_STATUS}:latest" \
  -var="grafana_admin_password=<your-secure-password>"
```

Optional variables:

| Variable | Default | Purpose |
|---|---|---|
| `aws_region` | `us-east-1` | AWS region |
| `cluster_name` | `fdb-gateway` | EKS cluster name and resource prefix |
| `node_instance_type` | `r7i.2xlarge` | EC2 instance type |
| `node_desired_size` | `3` | Node count |
| `jwt_secret` | _(empty)_ | Enable JWT auth on the gateway |
| `fdb_storage_size` | `100Gi` | PVC size per FDB storage process |

**FDB async note**: The FDB operator reconciles asynchronously. If the gateway pods start in `CrashLoopBackOff` because the cluster file ConfigMap isn't ready yet, wait for the cluster to become available and restart:

```bash
kubectl get foundationdbcluster -n fdb fdb-cluster -w
# Wait until the cluster shows Ready, then:
kubectl rollout restart deployment/fdb-gateway -n fdb
kubectl rollout restart deployment/fdb-status-exporter -n fdb
```

## Configure kubectl

```bash
# From the Terraform output:
$(cd infra && terraform output -raw configure_kubectl)

# Or manually:
aws eks update-kubeconfig \
  --region "$(cd infra && terraform output -raw aws_region)" \
  --name "$(cd infra && terraform output -raw cluster_name)"
```

## Access Grafana

Get the LoadBalancer URL (provisioned by AWS NLB, may take a few minutes):

```bash
cd infra && terraform output grafana_url
```

Open the URL in a browser:
- **Username**: `admin`
- **Password**: the value passed to `grafana_admin_password`

Pre-loaded dashboards are in the **FDB** folder:
- **FDB Overview** — FoundationDB cluster health, process status, storage metrics, and latency
- **FDB Gateway** — gRPC server metrics, per-method latency, transaction rates, and active connections

To access Grafana without the LoadBalancer (port-forward):

```bash
kubectl port-forward -n monitoring svc/kube-prometheus-stack-grafana 3000:80
# Open http://localhost:3000
```

## Useful kubectl commands

```bash
# Cluster nodes
kubectl get nodes

# All resources in the fdb namespace
kubectl get all -n fdb

# FDB cluster status (wait for Available)
kubectl get foundationdbcluster -n fdb

# FDB cluster detail
kubectl describe foundationdbcluster -n fdb fdb-cluster

# Tail gateway logs
kubectl logs -n fdb -l app=fdb-gateway -f

# Tail status-exporter logs
kubectl logs -n fdb -l app=fdb-status-exporter -f

# Port-forward gRPC endpoint locally
kubectl port-forward -n fdb svc/fdb-gateway 50051:50051

# Check Prometheus scrape targets
kubectl port-forward -n monitoring svc/kube-prometheus-stack-prometheus 9090:9090
# Open http://localhost:9090/targets

# Connect to fdbcli via an operator sidecar
kubectl exec -n fdb -it \
  "$(kubectl get pod -n fdb -l foundationdb.org/fdb-process-class=storage \
     -o jsonpath='{.items[0].metadata.name}')" \
  -c foundationdb-kubernetes-sidecar -- fdbcli
```

[Back to README](../README.md)
