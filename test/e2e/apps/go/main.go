package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
)

func main() {
	ctx := context.Background()
	exporter, err := otlptracegrpc.New(ctx, otlptracegrpc.WithEndpoint("log-sentinel-collector-traces.log-sentinel-collector.svc:4317"), otlptracegrpc.WithInsecure())
	if err != nil {
		panic(err)
	}
	serviceName := os.Getenv("OTEL_SERVICE_NAME")
	provider := trace.NewTracerProvider(trace.WithBatcher(exporter), trace.WithResource(resource.NewWithAttributes("", attribute.String("service.name", serviceName))))
	defer provider.Shutdown(ctx)
	otel.SetTracerProvider(provider)
	tracer := otel.Tracer("e2e-go")
	levels := []string{"DEBUG", "INFO", "WARN", "ERROR"}
	sequence := 0
	for {
		fmt.Printf("e2e-go sequence=%d level=%s\n", sequence, levels[sequence%len(levels)])
		if sequence%5 == 4 {
			fmt.Fprintf(os.Stdout, `{"sequence":%d,"password":"secret123"}
`, sequence)
		}
		parentContext, parentSpan := tracer.Start(ctx, "parent")
		_, childSpan := tracer.Start(parentContext, "child")
		childSpan.End()
		parentSpan.End()
		sequence++
		time.Sleep(2 * time.Second)
	}
}
