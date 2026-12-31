package observability

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.34.0"
	"go.opentelemetry.io/otel/trace"
)

// InitTracing installs an OpenTelemetry TracerProvider with W3C TraceContext
// propagation and returns a shutdown hook. Swap in an OTLP exporter via
// sdktrace.WithBatcher(...) when connecting Jaeger, Tempo, or Grafana Cloud.
func InitTracing(serviceName string) (func(context.Context) error, error) {
	res, err := resource.New(
		context.Background(),
		resource.WithAttributes(semconv.ServiceName(serviceName)),
	)
	if err != nil {
		return nil, err
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	return tp.Shutdown, nil
}

// Tracer returns the shared package tracer for lucid spans.
func Tracer() trace.Tracer {
	return otel.Tracer("github.com/iabasraza/lucid")
}
