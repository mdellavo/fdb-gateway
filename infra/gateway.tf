# Both fdb-gateway and fdb-status-exporter mount the FDB cluster file from the
# ConfigMap the operator creates: <fdb_cluster_name>-config, key "cluster-file".

# ── fdb-gateway ───────────────────────────────────────────────────────────────

resource "kubernetes_deployment_v1" "gateway" {
  metadata {
    name      = "fdb-gateway"
    namespace = kubernetes_namespace_v1.fdb.metadata[0].name
    labels    = { app = "fdb-gateway" }
  }

  spec {
    replicas = 2

    selector {
      match_labels = { app = "fdb-gateway" }
    }

    template {
      metadata {
        labels = { app = "fdb-gateway" }
      }

      spec {
        container {
          name  = "fdb-gateway"
          image = var.gateway_image

          port {
            name           = "grpc"
            container_port = 50051
            protocol       = "TCP"
          }

          port {
            name           = "metrics"
            container_port = 9090
            protocol       = "TCP"
          }

          env {
            name  = "FDB_CLUSTER_FILE"
            value = "/etc/foundationdb/fdb.cluster"
          }
          env {
            name  = "LISTEN_ADDR"
            value = "0.0.0.0:50051"
          }
          env {
            name  = "METRICS_ADDR"
            value = "0.0.0.0:9090"
          }
          env {
            name  = "RUST_LOG"
            value = "info"
          }

          # JWT_SECRET is optional — only injected when the variable is non-empty
          dynamic "env" {
            for_each = var.jwt_secret != "" ? [1] : []
            content {
              name  = "JWT_SECRET"
              value = var.jwt_secret
            }
          }

          volume_mount {
            name       = "fdb-cluster-file"
            mount_path = "/etc/foundationdb"
            read_only  = true
          }

          resources {
            requests = {
              cpu    = "1"
              memory = "2Gi"
            }
            limits = {
              cpu    = "2"
              memory = "4Gi"
            }
          }

          liveness_probe {
            http_get {
              path = "/healthz/live"
              port = 9090
            }
            initial_delay_seconds = 15
            period_seconds        = 20
          }

          readiness_probe {
            http_get {
              path = "/healthz/ready"
              port = 9090
            }
            initial_delay_seconds = 5
            period_seconds        = 10
          }
        }

        volume {
          name = "fdb-cluster-file"
          config_map {
            name = "${var.fdb_cluster_name}-config"
            items {
              key  = "cluster-file"
              path = "fdb.cluster"
            }
          }
        }
      }
    }
  }

  depends_on = [kubectl_manifest.fdb_cluster]
}

resource "kubernetes_service_v1" "gateway" {
  metadata {
    name      = "fdb-gateway"
    namespace = kubernetes_namespace_v1.fdb.metadata[0].name
    labels    = { app = "fdb-gateway" }
  }

  spec {
    selector = { app = "fdb-gateway" }
    type     = "ClusterIP"

    port {
      name        = "grpc"
      port        = 50051
      target_port = 50051
      protocol    = "TCP"
    }

    port {
      name        = "metrics"
      port        = 9090
      target_port = 9090
      protocol    = "TCP"
    }
  }
}

# ── fdb-status-exporter ───────────────────────────────────────────────────────

resource "kubernetes_deployment_v1" "status_exporter" {
  metadata {
    name      = "fdb-status-exporter"
    namespace = kubernetes_namespace_v1.fdb.metadata[0].name
    labels    = { app = "fdb-status-exporter" }
  }

  spec {
    replicas = 1

    selector {
      match_labels = { app = "fdb-status-exporter" }
    }

    template {
      metadata {
        labels = { app = "fdb-status-exporter" }
      }

      spec {
        container {
          name  = "fdb-status-exporter"
          image = var.status_exporter_image

          port {
            name           = "metrics"
            container_port = 9091
            protocol       = "TCP"
          }

          env {
            name  = "FDB_CLUSTER_FILE"
            value = "/etc/foundationdb/fdb.cluster"
          }
          env {
            name  = "METRICS_ADDR"
            value = "0.0.0.0:9091"
          }
          env {
            name  = "SCRAPE_INTERVAL_SECS"
            value = "15"
          }
          env {
            name  = "RUST_LOG"
            value = "info"
          }

          volume_mount {
            name       = "fdb-cluster-file"
            mount_path = "/etc/foundationdb"
            read_only  = true
          }

          resources {
            requests = {
              cpu    = "100m"
              memory = "128Mi"
            }
            limits = {
              cpu    = "500m"
              memory = "512Mi"
            }
          }

          liveness_probe {
            http_get {
              path = "/healthz/live"
              port = 9091
            }
            initial_delay_seconds = 15
            period_seconds        = 20
          }

          readiness_probe {
            http_get {
              path = "/healthz/ready"
              port = 9091
            }
            initial_delay_seconds = 20
            period_seconds        = 10
          }
        }

        volume {
          name = "fdb-cluster-file"
          config_map {
            name = "${var.fdb_cluster_name}-config"
            items {
              key  = "cluster-file"
              path = "fdb.cluster"
            }
          }
        }
      }
    }
  }

  depends_on = [kubectl_manifest.fdb_cluster]
}

resource "kubernetes_service_v1" "status_exporter" {
  metadata {
    name      = "fdb-status-exporter"
    namespace = kubernetes_namespace_v1.fdb.metadata[0].name
    labels    = { app = "fdb-status-exporter" }
  }

  spec {
    selector = { app = "fdb-status-exporter" }
    type     = "ClusterIP"

    port {
      name        = "metrics"
      port        = 9091
      target_port = 9091
      protocol    = "TCP"
    }
  }
}
