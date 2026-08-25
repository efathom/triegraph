package obs

import (
	"context"
	"log"
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// ExporterEnv names the environment variable that selects the trace
// exporter. Exported so callers and tests refer to the one spelling.
const ExporterEnv = "TRIEGRAPH_OTEL_EXPORTER"

// InitTracer installs the process-global TracerProvider and returns a
// shutdown func that flushes remaining spans (call it on process exit; for
// the no-op path it is a no-op).
//
// Default (TRIEGRAPH_OTEL_EXPORTER unset or "noop"): a no-op provider, so
// dev and test runs allocate nothing and never block on an endpoint.
//
// "stdout": a real provider exporting spans to stdout — the cheapest way to
// exercise the trace path end-to-end before OTLP wiring lands at M1
// (spec §13.2).
//
// RPC/query spans are created later via obs.Tracer(); every request already
// carries a trace ID per plan rule 5 (spec §11.4).
func InitTracer(service string) (shutdown func(context.Context) error) {
	switch os.Getenv(ExporterEnv) {
	case "stdout":
		exp, err := stdouttrace.New()
		if err != nil {
			log.Printf("obs: stdout exporter: %v; using noop", err)
			otel.SetTracerProvider(noop.NewTracerProvider())
			return func(context.Context) error { return nil }
		}
		res, err := resource.Merge(
			resource.Default(),
			resource.NewSchemaless(attribute.String("service.name", service)),
		)
		if err != nil {
			log.Printf("obs: resource: %v; using noop", err)
			otel.SetTracerProvider(noop.NewTracerProvider())
			return func(context.Context) error { return nil }
		}
		tp := sdktrace.NewTracerProvider(
			sdktrace.WithBatcher(exp),
			sdktrace.WithResource(res),
		)
		otel.SetTracerProvider(tp)
		return tp.Shutdown
	default:
		otel.SetTracerProvider(noop.NewTracerProvider())
		return func(context.Context) error { return nil }
	}
}

// Tracer returns a named tracer from the global provider.
func Tracer(name string) trace.Tracer { return otel.Tracer(name) }
