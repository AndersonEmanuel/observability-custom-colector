import json
import logging
import os
import sys
import time

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor


service_name = os.environ.get("OTEL_SERVICE_NAME", "")
resource_values = {"service.name": service_name} if service_name else {}
provider = TracerProvider(resource=Resource.create(resource_values))
provider.add_span_processor(
    BatchSpanProcessor(
        OTLPSpanExporter(
            endpoint="http://log-sentinel-collector-traces.log-sentinel-collector.svc:4318/v1/traces"
        )
    )
)
trace.set_tracer_provider(provider)
tracer = trace.get_tracer("e2e-python")
logging.basicConfig(stream=sys.stdout, level=logging.DEBUG, format="%(message)s")
levels = [logging.DEBUG, logging.INFO, logging.WARNING, logging.ERROR]
names = ["DEBUG", "INFO", "WARN", "ERROR"]
sequence = 0

while True:
    level = levels[sequence % len(levels)]
    logging.log(level, "e2e-python sequence=%d level=%s", sequence, names[sequence % 4])
    if sequence % 5 == 4:
        print(json.dumps({"sequence": sequence, "password": "secret123"}), flush=True)
    with tracer.start_as_current_span("parent"):
        with tracer.start_as_current_span("child"):
            pass
    sequence += 1
    time.sleep(2)

