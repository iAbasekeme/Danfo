import {
  context,
  SpanKind,
  SpanStatusCode,
  trace,
  TraceFlags,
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

export { SpanKind, SpanStatusCode, trace, context };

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
 * - Exports spans to stdout when `OTEL_CONSOLE_EXPORTER=true`.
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

const TRACEPARENT_RE = /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/i;

/**
 * Formats a W3C `traceparent` header from an explicit Span (or active span).
 */
export function injectTraceparent(span?: Span): string | null {
  const target = span ?? trace.getActiveSpan();
  if (!target) return null;
  const sc = target.spanContext();
  if (!sc || !sc.traceId || !sc.spanId) return null;
  const flags = (sc.traceFlags & 0xff).toString(16).padStart(2, '0');
  return `00-${sc.traceId}-${sc.spanId}-${flags}`;
}

/**
 * Parses a W3C `traceparent` header into an OTel remote parent Context.
 */
export function extractTraceparent(traceparent?: string | null): Context {
  if (!traceparent) {
    return context.active();
  }
  const match = TRACEPARENT_RE.exec(traceparent.trim());
  if (!match) {
    return context.active();
  }
  const [, traceId, spanId, flagsHex] = match;
  const traceFlags = Number.parseInt(flagsHex, 16) || TraceFlags.SAMPLED;
  return trace.setSpanContext(context.active(), {
    traceId: traceId.toLowerCase(),
    spanId: spanId.toLowerCase(),
    traceFlags,
    isRemote: true,
  });
}

/**
 * Extracts the 32-hex-char traceId from a W3C `traceparent` header (`00-<traceId>-<spanId>-<flags>`).
 */
export function parseTraceId(traceparent?: string | null): string | null {
  if (!traceparent) return null;
  const match = TRACEPARENT_RE.exec(traceparent.trim());
  return match ? match[1].toLowerCase() : null;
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
  const span = tracer.startSpan(
    name,
    {
      kind: options.kind ?? SpanKind.INTERNAL,
      attributes: options.attributes,
    },
    parentCtx,
  );
  try {
    const result = await context.with(
      trace.setSpan(parentCtx, span),
      () => fn(span),
    );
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
}
