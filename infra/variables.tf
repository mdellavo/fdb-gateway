variable "aws_region" {
  description = "AWS region to deploy into"
  type        = string
  default     = "us-east-1"
}

variable "cluster_name" {
  description = "EKS cluster name (also used as prefix for VPC, ECR, and IAM resources)"
  type        = string
  default     = "fdb-gateway"
}

variable "fdb_cluster_name" {
  description = "Name for the FoundationDBCluster CR (operator creates ConfigMap named <name>-config)"
  type        = string
  default     = "fdb-cluster"
}

variable "vpc_cidr" {
  description = "CIDR block for the VPC"
  type        = string
  default     = "10.0.0.0/16"
}

variable "kubernetes_version" {
  description = "EKS Kubernetes version"
  type        = string
  default     = "1.32"
}

variable "node_instance_type" {
  description = "EC2 instance type for EKS nodes"
  type        = string
  default     = "r7i.2xlarge"
}

variable "node_min_size" {
  description = "Minimum number of nodes in the managed node group"
  type        = number
  default     = 2
}

variable "node_desired_size" {
  description = "Desired number of nodes in the managed node group"
  type        = number
  default     = 3
}

variable "node_max_size" {
  description = "Maximum number of nodes in the managed node group"
  type        = number
  default     = 5
}

variable "gateway_image" {
  description = "Full ECR image URI for fdb-gateway, e.g. 123456789.dkr.ecr.us-east-1.amazonaws.com/fdb-gateway/fdb-gateway:latest"
  type        = string
}

variable "status_exporter_image" {
  description = "Full ECR image URI for fdb-status-exporter"
  type        = string
}

variable "grafana_admin_password" {
  description = "Grafana admin password"
  type        = string
  sensitive   = true
}

variable "jwt_secret" {
  description = "Optional JWT secret for fdb-gateway authentication. Leave empty to disable JWT auth."
  type        = string
  default     = ""
  sensitive   = true
}

variable "fdb_storage_size" {
  description = "Storage size per FDB storage process PVC"
  type        = string
  default     = "100Gi"
}

variable "grafana_storage_size" {
  description = "Storage size for Grafana persistence PVC"
  type        = string
  default     = "10Gi"
}

variable "tags" {
  description = "Additional tags to apply to all AWS resources"
  type        = map(string)
  default     = {}
}
