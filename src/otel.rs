use opentelemetry::propagation::{Extractor, Injector};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use tonic::metadata::{MetadataKey, MetadataMap, MetadataValue};
use tonic::service::Interceptor;
use tonic::{Request, Status};

// ---- Carrier adapters ----

/// Adapts tonic's [`MetadataMap`] to the OTel [`Extractor`] interface so
/// [`TraceContextPropagator`] can read `traceparent` / `tracestate` from
/// incoming gRPC request metadata.
struct MetadataExtractor<'a>(&'a MetadataMap);

impl Extractor for MetadataExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0
            .keys()
            .filter_map(|k| match k {
                tonic::metadata::KeyRef::Ascii(k) => Some(k.as_str()),
                tonic::metadata::KeyRef::Binary(_) => None,
            })
            .collect()
    }
}

/// Adapts tonic's [`MetadataMap`] to the OTel [`Injector`] interface so
/// [`TraceContextPropagator`] can write `traceparent` / `tracestate` into
/// outgoing gRPC request metadata.
pub struct MetadataInjector<'a>(pub &'a mut MetadataMap);

impl Injector for MetadataInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        // OTel only produces lowercase ASCII header names and printable values.
        if let Ok(key) = MetadataKey::from_bytes(key.as_bytes()) {
            if let Ok(val) = MetadataValue::try_from(&value) {
                self.0.insert(key, val);
            }
        }
    }
}

// ---- Server interceptor ----

/// Tonic interceptor that extracts a W3C `traceparent` from incoming gRPC
/// request metadata and stores the resulting [`opentelemetry::Context`] in the
/// request extensions.
///
/// Handlers retrieve the context with:
/// ```ignore
/// let parent_cx = request.extensions().get::<opentelemetry::Context>().cloned().unwrap_or_default();
/// ```
/// and then attach their span as a child via [`tracing_opentelemetry::OpenTelemetrySpanExt::set_parent`].
#[derive(Clone)]
pub struct TracingInterceptor;

impl Interceptor for TracingInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        use opentelemetry::propagation::TextMapPropagator;
        let propagator = TraceContextPropagator::new();
        let parent_cx = propagator.extract(&MetadataExtractor(req.metadata()));
        req.extensions_mut().insert(parent_cx);
        Ok(req)
    }
}

// ---- Tracer initialisation ----

/// Initialise the global OTel tracer provider and W3C text-map propagator.
///
/// Returns `Err` (and leaves a no-op tracer in place) when:
/// - `OTEL_SDK_DISABLED=true` is set, or
/// - `OTEL_EXPORTER_OTLP_ENDPOINT` is not explicitly set.
///   Requiring an explicit endpoint avoids the `BatchSpanProcessor.Flush.ExportError`
///   noise that the SDK's localhost:4317 default produces when Jaeger isn't running.
///
/// Returns the [`opentelemetry_sdk::trace::TracerProvider`] so the caller can
/// shut it down cleanly (flushes the batch) before process exit.
pub fn init_tracer() -> anyhow::Result<opentelemetry_sdk::trace::TracerProvider> {
    use opentelemetry::KeyValue;
    use opentelemetry_sdk::Resource;

    if std::env::var("OTEL_SDK_DISABLED")
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
    {
        anyhow::bail!("disabled via OTEL_SDK_DISABLED=true");
    }

    // Require an explicit endpoint.  The SDK default (localhost:4317) causes
    // BatchSpanProcessor to log ERROR on every flush when nothing is listening.
    std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .map_err(|_| anyhow::anyhow!("OTEL_EXPORTER_OTLP_ENDPOINT not set — tracing disabled"))?;

    let service_name =
        std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| "fdb-gateway".to_string());

    let resource = Resource::new(vec![KeyValue::new("service.name", service_name)]);

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .build()
        .map_err(|e| anyhow::anyhow!("OTLP span exporter: {e}"))?;

    let provider = opentelemetry_sdk::trace::TracerProvider::builder()
        .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
        .with_resource(resource)
        .build();

    // Register as the global provider so `opentelemetry::global::tracer()` works.
    opentelemetry::global::set_tracer_provider(provider.clone());

    // Register the W3C Trace Context propagator globally so both the server
    // interceptor and client interceptor can use `get_text_map_propagator`.
    opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());

    Ok(provider)
}
