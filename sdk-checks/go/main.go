// Sends one fixed scenario to an OTLP endpoint with the OpenTelemetry Go
// SDK, gzip compressed. Usage: sdk-check <grpc|http> <host:port>
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func main() {
	ctx := context.Background()
	if len(os.Args) != 3 || (os.Args[1] != "grpc" && os.Args[1] != "http") {
		log.Fatal("usage: sdk-check <grpc|http> <host:port>")
	}
	grpc, addr := os.Args[1] == "grpc", os.Args[2]
	name := "go-http"
	var te sdktrace.SpanExporter
	var me sdkmetric.Exporter
	var le sdklog.Exporter
	var err error
	if grpc {
		name = "go-grpc"
		te, err = otlptracegrpc.New(ctx, otlptracegrpc.WithEndpoint(addr), otlptracegrpc.WithInsecure(), otlptracegrpc.WithCompressor("gzip"))
		if err != nil {
			log.Fatal(err)
		}
		me, err = otlpmetricgrpc.New(ctx, otlpmetricgrpc.WithEndpoint(addr), otlpmetricgrpc.WithInsecure(), otlpmetricgrpc.WithCompressor("gzip"))
		if err != nil {
			log.Fatal(err)
		}
		le, err = otlploggrpc.New(ctx, otlploggrpc.WithEndpoint(addr), otlploggrpc.WithInsecure(), otlploggrpc.WithCompressor("gzip"))
	} else {
		te, err = otlptracehttp.New(ctx, otlptracehttp.WithEndpoint(addr), otlptracehttp.WithInsecure(), otlptracehttp.WithCompression(otlptracehttp.GzipCompression))
		if err != nil {
			log.Fatal(err)
		}
		me, err = otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpoint(addr), otlpmetrichttp.WithInsecure(), otlpmetrichttp.WithCompression(otlpmetrichttp.GzipCompression))
		if err != nil {
			log.Fatal(err)
		}
		le, err = otlploghttp.New(ctx, otlploghttp.WithEndpoint(addr), otlploghttp.WithInsecure(), otlploghttp.WithCompression(otlploghttp.GzipCompression))
	}
	if err != nil {
		log.Fatal(err)
	}
	res := resource.NewSchemaless(attribute.String("service.name", name), attribute.String("service.version", "1.2.3"))
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(te), sdktrace.WithResource(res))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(me)),
		sdkmetric.WithView(sdkmetric.NewView(sdkmetric.Instrument{Name: "payload"},
			sdkmetric.Stream{Aggregation: sdkmetric.AggregationBase2ExponentialHistogram{MaxSize: 160, MaxScale: 20}})))

	lp := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(le)))
	lg := lp.Logger("check")
	emit := func(ctx context.Context, sev otellog.Severity, text, body string) {
		var rec otellog.Record
		rec.SetTimestamp(time.Now())
		rec.SetSeverity(sev)
		rec.SetSeverityText(text)
		rec.SetBody(attribute.StringValue(body))
		rec.AddAttributes(attribute.String("table", "orders"))
		lg.Emit(ctx, rec)
	}

	tr := tp.Tracer("check")
	m := mp.Meter("check")
	c, _ := m.Int64Counter("requests")
	h, _ := m.Float64Histogram("latency", metric.WithUnit("ms"))
	e, _ := m.Float64Histogram("payload", metric.WithUnit("By"))
	_, _ = m.Int64ObservableGauge("queue_depth", metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
		o.Observe(7)
		return nil
	}))

	ctx2, root := tr.Start(ctx, "GET /orders", trace.WithSpanKind(trace.SpanKindServer))
	emit(ctx2, otellog.SeverityInfo, "INFO", "handling /orders")
	_, child := tr.Start(ctx2, "SELECT orders", trace.WithSpanKind(trace.SpanKindClient))
	child.RecordError(errors.New("connection reset"))
	child.SetStatus(codes.Error, "connection reset")
	child.End()
	emit(ctx2, otellog.SeverityError, "ERROR", "db failed for orders")
	c.Add(ctx, 3, metric.WithAttributes(attribute.String("route", "/orders")))
	for _, v := range []float64{5, 12, 40, 250} {
		h.Record(ctx, v)
		e.Record(ctx, v*100)
	}
	root.End()
	if err := tp.Shutdown(ctx); err != nil {
		log.Fatal("trace: ", err)
	}
	if err := mp.Shutdown(ctx); err != nil {
		log.Fatal("metric: ", err)
	}
	if err := lp.Shutdown(ctx); err != nil {
		log.Fatal("log: ", err)
	}
}
