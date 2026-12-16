const { NodeSDK } = require('@opentelemetry/sdk-node');
const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-http');

const sdk = new NodeSDK({
  traceExporter: new OTLPTraceExporter({
    url: 'http://log-sentinel-collector-traces.log-sentinel-collector.svc:4318/v1/traces'
  })
});
sdk.start();
const { trace, context } = require('@opentelemetry/api');
const tracer = trace.getTracer('e2e-node');
const levels = ['DEBUG', 'INFO', 'WARN', 'ERROR'];
let sequence = 0;
setInterval(() => {
  console.log(`e2e-node sequence=${sequence} level=${levels[sequence % levels.length]}`);
  if (sequence % 5 === 4) console.log(JSON.stringify({ sequence, password: 'secret123' }));
  const parent = tracer.startSpan('parent');
  const child = tracer.startSpan('child', undefined, trace.setSpan(context.active(), parent));
  child.end();
  parent.end();
  sequence += 1;
}, 2000);

