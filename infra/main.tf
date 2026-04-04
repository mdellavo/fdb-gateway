provider "aws" {
  region = var.aws_region

  default_tags {
    tags = merge(var.tags, {
      Project   = "fdb-gateway"
      ManagedBy = "terraform"
    })
  }
}

# The kubernetes, helm, and kubectl providers authenticate to EKS using the
# aws CLI exec plugin. They reference module.eks outputs, so they cannot be
# initialised until after the EKS cluster is created (see README for the
# phased apply workflow).
locals {
  kubeconfig_exec = {
    api_version = "client.authentication.k8s.io/v1beta1"
    command     = "aws"
    args = [
      "eks", "get-token",
      "--cluster-name", module.eks.cluster_name,
      "--region", var.aws_region,
    ]
  }
}

provider "kubernetes" {
  host                   = module.eks.cluster_endpoint
  cluster_ca_certificate = base64decode(module.eks.cluster_certificate_authority_data)

  exec {
    api_version = local.kubeconfig_exec.api_version
    command     = local.kubeconfig_exec.command
    args        = local.kubeconfig_exec.args
  }
}

provider "helm" {
  kubernetes = {
    host                   = module.eks.cluster_endpoint
    cluster_ca_certificate = base64decode(module.eks.cluster_certificate_authority_data)

    exec = {
      api_version = local.kubeconfig_exec.api_version
      command     = local.kubeconfig_exec.command
      args        = local.kubeconfig_exec.args
    }
  }
}

provider "kubectl" {
  host                   = module.eks.cluster_endpoint
  cluster_ca_certificate = base64decode(module.eks.cluster_certificate_authority_data)
  load_config_file       = false

  exec {
    api_version = local.kubeconfig_exec.api_version
    command     = local.kubeconfig_exec.command
    args        = local.kubeconfig_exec.args
  }
}
