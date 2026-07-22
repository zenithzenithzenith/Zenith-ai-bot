import logging
import os
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

def init_tracer():
    # Define resource metadata
    resource = Resource.create(attributes={
        "service.name": "ai_news_bot",
        "service.version": "1.1.0"
    })
    
    provider = TracerProvider(resource=resource)
    
    # Check if OTLP endpoint is configured in env (e.g. OTEL_EXPORTER_OTLP_ENDPOINT)
    # Defaulting to an endpoint URL or local dev endpoint
    otlp_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318/v1/traces")
    
    try:
        # Use HTTP OTLP exporter as default fallback
        exporter = OTLPSpanExporter(endpoint=otlp_endpoint)
        processor = BatchSpanProcessor(exporter)
        provider.add_span_processor(processor)
        logging.info(f"OpenTelemetry OTLPSpanExporter configured with endpoint: {otlp_endpoint}")
    except Exception as e:
        # In case configuration/endpoint parsing fails, fallback to console or local logger without crashing
        logging.warning(f"Failed to initialize OTLPSpanExporter: {e}. Falling back to ConsoleSpanExporter.")
        exporter = ConsoleSpanExporter()
        processor = BatchSpanProcessor(exporter)
        provider.add_span_processor(processor)
        
    trace.set_tracer_provider(provider)

# Run initialization
try:
    init_tracer()
except Exception as e:
    logging.error(f"Failed to set global TracerProvider: {e}")

# Global tracer instance
tracer = trace.get_tracer("ai_news_bot")
