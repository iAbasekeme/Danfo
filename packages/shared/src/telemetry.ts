import {
  context,
  propagation,
  SpanKind,
  SpanStatusCode,
  trace,
  type Context,
  type Span,
  type Tracer,
} from '@opentelemetry/api';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { Resource } from '@opentelemetry/resources';
import {
  BasicTracerProvider,
  BatchSpanProcessor,
  ConsoleSpanExporter,
  SimpleSpanProcessor,
  type SpanProcessor,
} from '@opentelemetry/sdk-trace-base';

export { SpanKind, SpanStatusCode, trace, context, propagation };

let initializedProvider: BasicTracerProvider | null = null;

export interface InitTracingOptions {
  serviceName: string;
  otlpEndpoint?: string;
  consoleExport?: boolean;
}

/**
 * Initializes OpenTelemetry tracing for a Danfo service (API, Scheduler, or Worker).
 * - Always registers a BasicTracerProvider so W3C traceparent IDs are generated & propagated.
 * - Exports spans via OTLP HTTP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
 * - Exports spans to stdout when `OTEL_CONSOLE_EXPORTER=true` (great for local debugging).
 */
export function initTracing(options: InitTracingOptions): BasicTracerProvider {
  if (initializedProvider) {
    return initializedProvider;
  }

  const otlpEndpoint =
    options.otlpEndpoint ?? process.env.OTEL_EXPORTER_OTLP_ENDPOINT;
  const consoleExport =
    options.consoleExport ?? process.env.OTEL_CONSOLE_EXPORTER === 'true';

  const spanProcessors: SpanProcessor[] = [];
  if (otlpEndpoint) {
    spanProcessors.push(
      new BatchSpanProcessor(
        new OTLPTraceExporter({
          url: otlpEndpoint.endsWith('/v1/traces')
            ? otlpEndpoint
            : `${otlpEndpoint.replace(/\/+$/, '')}/v1/traces`,
        }),
      ),
    );
  }
  if (consoleExport) {
    spanProcessors.push(new SimpleSpanProcessor(new ConsoleSpanExporter()));
  }

  const provider = new BasicTracerProvider({
    resource: new Resource({
      'service.name': options.serviceName,
    }),
    spanProcessors,
  });

  provider.register();
  initializedProvider = provider;
  return provider;
}

export async function shutdownTracing(): Promise<void> {
  if (initializedProvider) {
    await initializedProvider.shutdown();
    initializedProvider = null;
  }
}

export function getTracer(name = 'danfo'): Tracer {
  return trace.getTracer(name);
}

/**
 * Injects the active (or provided) OTel context into a W3C `traceparent` string.
 */
export function injectTraceparent(ctx: Context = context.active()): string | null {
  const carrier: Record<string, string> = {};
  propagation.inject(ctx, carrier);
  return carrier.traceparent ?? null;
}

/**
 * Extracts a W3C `traceparent` string into an OTel Context for child spans.
 */
export function extractTraceparent(traceparent?: string | null): Context {
  if (!traceparent) {
    return context.active();
  }
  return propagation.extract(context.active(), { traceparent });
}

/**
 * Extracts the 32-hex-char traceId from a W3C `traceparent` header (`00-<traceId>-<spanId>-<flags>`).
 */
export function parseTraceId(traceparent?: string | null): string | null {
  if (!traceparent) return null;
  const parts = traceparent.split('-');
  return parts.length >= 4 && parts[1].length === 32 ? parts[1] : null;
}

export async function withSpan<T>(
  tracer: Tracer,
  name: string,
  options: {
    kind?: SpanKind;
    parentContext?: Context;
    attributes?: Record<string, string | number | boolean>;
  },
  fn: (span: Span) => Promise<T>,
): Promise<T> {
  const parentCtx = options.parentContext ?? context.active();
  return tracer.startActiveSpan(
    name,
    {
      kind: options.kind ?? SpanKind.INTERNAL,
      attributes: options.attributes,
    },
    parentCtx,
    async (span) => {
      try {
        const result = await fn(span);
        span.setStatus({ code: SpanStatusCode.OK });
        return result;
      } catch (err) {
        span.recordException(err instanceof Error ? err : new Error(String(err)));
        span.setStatus({
          code: SpanStatusCode.ERROR,
          message: err instanceof Error ? err.message : String(err),
        });
        throw err;
      } finally {
        span.end();
      }
    },
  );
}
