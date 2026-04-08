use opentelemetry::propagation::Injector;
use tonic::metadata::{MetadataKey, MetadataMap, MetadataValue};

/// Adapts tonic's [`MetadataMap`] to the OTel [`Injector`] interface so the
/// W3C Trace Context propagator can write `traceparent` / `tracestate` into
/// outgoing gRPC request metadata.
pub(crate) struct MetadataInjector<'a>(pub(crate) &'a mut MetadataMap);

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
