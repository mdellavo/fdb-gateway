locals {
  fdb_operator_version = "v2.25.0"
  fdb_crd_base         = "https://raw.githubusercontent.com/FoundationDB/fdb-kubernetes-operator/${local.fdb_operator_version}/config/crd/bases"

  # Resource kinds that are cluster-scoped and must not have a namespace override
  cluster_scoped_kinds = toset(["ClusterRole", "ClusterRoleBinding", "CustomResourceDefinition"])
}

# ── Namespace ─────────────────────────────────────────────────────────────────

resource "kubernetes_namespace_v1" "fdb" {
  metadata {
    name   = "fdb"
    labels = { name = "fdb" }
  }

  depends_on = [module.eks]
}

# ── FDB Operator CRDs ─────────────────────────────────────────────────────────
# CRDs are applied before the operator deployment so the API types exist.
# gavinbunney/kubectl skips server-side schema validation at plan time,
# avoiding the chicken-and-egg problem with kubernetes_manifest.

data "http" "fdb_cluster_crd" {
  url = "${local.fdb_crd_base}/apps.foundationdb.org_foundationdbclusters.yaml"
}

data "http" "fdb_backup_crd" {
  url = "${local.fdb_crd_base}/apps.foundationdb.org_foundationdbbackups.yaml"
}

data "http" "fdb_restore_crd" {
  url = "${local.fdb_crd_base}/apps.foundationdb.org_foundationdbrestores.yaml"
}

resource "kubectl_manifest" "fdb_crds" {
  for_each = {
    clusters = data.http.fdb_cluster_crd.response_body
    backups  = data.http.fdb_backup_crd.response_body
    restores = data.http.fdb_restore_crd.response_body
  }

  yaml_body = each.value

  depends_on = [module.eks]
}

# ── FDB Operator Deployment ───────────────────────────────────────────────────
# The operator Helm chart is not published to any public registry.
# Fetch the versioned deployment.yaml from GitHub and split it into
# individual resources. Cluster-scoped resources (ClusterRole etc.) are
# applied without a namespace override; namespaced resources are deployed
# into the fdb namespace.

data "http" "fdb_operator_deployment" {
  url = "https://raw.githubusercontent.com/FoundationDB/fdb-kubernetes-operator/${local.fdb_operator_version}/config/samples/deployment.yaml"
}

data "kubectl_file_documents" "fdb_operator" {
  content = data.http.fdb_operator_deployment.response_body
}

resource "kubectl_manifest" "fdb_operator_cluster_scoped" {
  for_each = {
    for k, v in data.kubectl_file_documents.fdb_operator.manifests : k => v
    if contains(local.cluster_scoped_kinds, yamldecode(v).kind)
  }

  yaml_body = each.value

  depends_on = [
    kubectl_manifest.fdb_crds,
    kubernetes_namespace_v1.fdb,
  ]
}

resource "kubectl_manifest" "fdb_operator_namespaced" {
  for_each = {
    for k, v in data.kubectl_file_documents.fdb_operator.manifests : k => v
    if !contains(local.cluster_scoped_kinds, yamldecode(v).kind)
  }

  yaml_body          = each.value
  override_namespace = kubernetes_namespace_v1.fdb.metadata[0].name

  depends_on = [kubectl_manifest.fdb_operator_cluster_scoped]
}

# ── FoundationDBCluster CR ────────────────────────────────────────────────────
# version must match the FDB client library installed in the gateway and
# status-exporter Docker images (foundationdb-clients_7.3.29-1_amd64.deb).

resource "kubectl_manifest" "fdb_cluster" {
  yaml_body = yamlencode({
    apiVersion = "apps.foundationdb.org/v1beta2"
    kind       = "FoundationDBCluster"
    metadata = {
      name      = var.fdb_cluster_name
      namespace = kubernetes_namespace_v1.fdb.metadata[0].name
    }
    spec = {
      version = "7.3.29"

      databaseConfiguration = {
        redundancy_mode = "double"
        storage_engine  = "ssd-2"
      }

      processCounts = {
        storage   = 3
        log       = 3
        stateless = 2
      }

      processes = {
        general = {
          volumeClaimTemplate = {
            spec = {
              storageClassName = kubernetes_storage_class_v1.gp3.metadata[0].name
              resources = {
                requests = { storage = var.fdb_storage_size }
              }
            }
          }
          podTemplate = {
            spec = {
              containers = [{
                name = "foundationdb"
                resources = {
                  requests = { cpu = "500m", memory = "1Gi" }
                  limits   = { cpu = "2", memory = "4Gi" }
                }
              }]
            }
          }
        }
      }

      automationOptions = {
        replacements = { enabled = true }
      }

      useExplicitListenAddress = true
    }
  })

  depends_on = [
    kubectl_manifest.fdb_operator_namespaced,
    kubernetes_storage_class_v1.gp3,
  ]
}
