output "cluster_name" {
  description = "EKS cluster name"
  value       = module.eks.cluster_name
}

output "aws_region" {
  description = "AWS region"
  value       = var.aws_region
}

output "cluster_endpoint" {
  description = "EKS cluster API server endpoint"
  value       = module.eks.cluster_endpoint
}

output "ecr_gateway_url" {
  description = "ECR repository URL for fdb-gateway"
  value       = aws_ecr_repository.gateway.repository_url
}

output "ecr_status_exporter_url" {
  description = "ECR repository URL for fdb-status-exporter"
  value       = aws_ecr_repository.status_exporter.repository_url
}

output "grafana_url" {
  description = "Grafana LoadBalancer URL (may take a few minutes to provision after apply)"
  value       = "http://${data.kubernetes_service_v1.grafana.status[0].load_balancer[0].ingress[0].hostname}"
}

output "configure_kubectl" {
  description = "Run this command to configure kubectl for the cluster"
  value       = "aws eks update-kubeconfig --region ${var.aws_region} --name ${module.eks.cluster_name}"
}
