package observability

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func StartTracing(ctx context.Context, service, endpoint string, ratio float64) (func() error, error) {
	if endpoint == "" {
		return func() error { return nil }, nil
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, fmt.Errorf("TRACE_OTLP_ENDPOINT must be an HTTP(S) URL")
	}
	exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint), otlptracehttp.WithTimeout(2*time.Second))
	if err != nil {
		return nil, fmt.Errorf("configure OTLP traces: %w", err)
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter, sdktrace.WithMaxQueueSize(2048), sdktrace.WithExportTimeout(2*time.Second)),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
	)
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return provider.Shutdown(ctx)
	}, nil
}

func StartSpan(ctx context.Context, name string, kind trace.SpanKind, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	ctx, span := otel.Tracer("hmdp-go").Start(ctx, name, append(options, trace.WithSpanKind(kind))...)
	if id, _ := ctx.Value(requestIDKey{}).(string); id != "" && span.IsRecording() {
		span.SetAttributes(attribute.String("hmdp.request_id", id))
	}
	return ctx, span
}

func TraceHeaders(ctx context.Context) map[string]string {
	if !trace.SpanContextFromContext(ctx).IsSampled() {
		return nil
	}
	headers := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, headers)
	if id, _ := ctx.Value(requestIDKey{}).(string); id != "" {
		headers["x-request-id"] = id
	}
	return headers
}

func RestoreTrace(ctx context.Context, headers map[string]string) context.Context {
	if id := headers["x-request-id"]; safeRequestID(id) {
		ctx = requestContext(ctx, id)
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(headers))
}
