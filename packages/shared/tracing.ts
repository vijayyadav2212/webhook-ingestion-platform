// Imported first by every service. Active only when OTEL_EXPORTER_OTLP_ENDPOINT is set.
if (process.env.OTEL_EXPORTER_OTLP_ENDPOINT) {
  const { NodeSDK } = require('@opentelemetry/sdk-node');
  const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-http');
  const { HttpInstrumentation } = require('@opentelemetry/instrumentation-http');
  const { PgInstrumentation } = require('@opentelemetry/instrumentation-pg');
  const sdk = new NodeSDK({
    serviceName: process.env.SERVICE_NAME ?? 'webhook',
    traceExporter: new OTLPTraceExporter(),
    instrumentations: [new HttpInstrumentation(), new PgInstrumentation()],
  });
  sdk.start();
  process.on('beforeExit', () => void sdk.shutdown());
}
export {};
