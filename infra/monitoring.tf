resource "kubernetes_namespace_v1" "monitoring" {
  metadata {
    name = "monitoring"
  }

  depends_on = [module.eks]
}

# ── Grafana dashboard ConfigMaps ───────────────────────────────────────────────
# The kube-prometheus-stack sidecar discovers ConfigMaps labelled
# grafana_dashboard=1 across all namespaces and loads them into Grafana.
# Both dashboard JSONs reference datasource uid "prometheus" — matched by the
# additionalDataSources entry in the helm values below.

resource "kubernetes_config_map_v1" "dashboard_fdb" {
  metadata {
    name      = "grafana-dashboard-fdb"
    namespace = kubernetes_namespace_v1.fdb.metadata[0].name
    labels = {
      grafana_dashboard = "1"
      grafana_folder    = "FDB"
    }
  }

  data = {
    "fdb.json" = file("${path.module}/../docker/grafana/dashboards/fdb.json")
  }
}

resource "kubernetes_config_map_v1" "dashboard_fdb_gateway" {
  metadata {
    name      = "grafana-dashboard-fdb-gateway"
    namespace = kubernetes_namespace_v1.fdb.metadata[0].name
    labels = {
      grafana_dashboard = "1"
      grafana_folder    = "FDB"
    }
  }

  data = {
    "fdb-gateway.json" = file("${path.module}/../docker/grafana/dashboards/fdb-gateway.json")
  }
}

# ── kube-prometheus-stack ────────────────────────────────────────────────────

resource "helm_release" "kube_prometheus_stack" {
  name             = "kube-prometheus-stack"
  namespace        = kubernetes_namespace_v1.monitoring.metadata[0].name
  repository       = "https://prometheus-community.github.io/helm-charts"
  chart            = "kube-prometheus-stack"
  version          = "82.17.1"
  create_namespace = false
  timeout          = 600

  values = [
    yamlencode({
      # ── Prometheus ───────────────────────────────────────────────────────────
      prometheus = {
        prometheusSpec = {
          # Static scrape configs for fdb-gateway and fdb-status-exporter.
          # These services are in the fdb namespace; Prometheus is in monitoring.
          additionalScrapeConfigs = [
            {
              job_name = "fdb-gateway"
              static_configs = [{
                targets = ["fdb-gateway.fdb.svc.cluster.local:9090"]
              }]
            },
            {
              job_name = "fdb-status-exporter"
              static_configs = [{
                targets = ["fdb-status-exporter.fdb.svc.cluster.local:9091"]
              }]
            },
          ]

          storageSpec = {
            volumeClaimTemplate = {
              spec = {
                storageClassName = "gp3"
                accessModes      = ["ReadWriteOnce"]
                resources = {
                  requests = { storage = "50Gi" }
                }
              }
            }
          }
        }
      }

      # ── Grafana ───────────────────────────────────────────────────────────────
      grafana = {
        adminPassword = var.grafana_admin_password

        # Provision our own Prometheus datasource with uid "prometheus" so the
        # dashboard JSON files resolve their datasource references correctly.
        # Disable the chart's default datasource provisioning to avoid conflicts.
        additionalDataSources = [{
          name      = "Prometheus"
          uid       = "prometheus"
          type      = "prometheus"
          url       = "http://kube-prometheus-stack-prometheus.monitoring.svc.cluster.local:9090"
          access    = "proxy"
          isDefault = true
          editable  = false
        }]

        sidecar = {
          datasources = {
            enabled                  = true
            defaultDatasourceEnabled = false # our additionalDataSources is the sole source
          }
          dashboards = {
            enabled          = true
            searchNamespace  = "ALL"
            label            = "grafana_dashboard"
            labelValue       = "1"
            folderAnnotation = "grafana_folder"
            provider = {
              foldersFromFilesStructure = true
            }
          }
        }

        persistence = {
          enabled          = true
          storageClassName = "gp3"
          size             = var.grafana_storage_size
          accessModes      = ["ReadWriteOnce"]
        }

        # Expose via AWS Network Load Balancer (internet-facing)
        service = {
          type = "LoadBalancer"
          annotations = {
            "service.beta.kubernetes.io/aws-load-balancer-type"            = "external"
            "service.beta.kubernetes.io/aws-load-balancer-scheme"          = "internet-facing"
            "service.beta.kubernetes.io/aws-load-balancer-nlb-target-type" = "ip"
          }
        }
      }
    })
  ]

  depends_on = [
    kubernetes_namespace_v1.monitoring,
    kubernetes_storage_class_v1.gp3,
    kubernetes_deployment_v1.gateway,
    kubernetes_deployment_v1.status_exporter,
  ]
}

# Data source used by the grafana_url output
data "kubernetes_service_v1" "grafana" {
  metadata {
    name      = "kube-prometheus-stack-grafana"
    namespace = kubernetes_namespace_v1.monitoring.metadata[0].name
  }

  depends_on = [helm_release.kube_prometheus_stack]
}
