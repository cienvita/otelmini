using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging;
using OpenTelemetry;
using OpenTelemetry.Exporter;
using OpenTelemetry.Logs;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

// Sends one fixed scenario to an OTLP endpoint with the OpenTelemetry .NET
// SDK. Usage: sdk-check <grpc|http> <host:port>
if (args.Length != 2 || (args[0] != "grpc" && args[0] != "http"))
{
    Console.Error.WriteLine("usage: sdk-check <grpc|http> <host:port>");
    return 2;
}
var grpc = args[0] == "grpc";
var baseUrl = "http://" + args[1];
var service = grpc ? "dotnet-grpc" : "dotnet-http";
var res = ResourceBuilder.CreateDefault().AddService(service, serviceVersion: "1.2.3");

void Configure(OtlpExporterOptions o, string path)
{
    o.Protocol = grpc ? OtlpExportProtocol.Grpc : OtlpExportProtocol.HttpProtobuf;
    o.Endpoint = new Uri(grpc ? baseUrl : baseUrl + path);
}

var source = new ActivitySource("check");
var meter = new Meter("check", "0.1");

using var tracer = Sdk.CreateTracerProviderBuilder().SetResourceBuilder(res).AddSource("check")
    .AddOtlpExporter(o => Configure(o, "/v1/traces")).Build();
using var metrics = Sdk.CreateMeterProviderBuilder().SetResourceBuilder(res).AddMeter("check")
    .AddView("payload", new Base2ExponentialBucketHistogramConfiguration())
    .AddOtlpExporter(o => Configure(o, "/v1/metrics")).Build();
using var loggers = LoggerFactory.Create(b => b.AddOpenTelemetry(o =>
{
    o.SetResourceBuilder(res);
    o.IncludeFormattedMessage = true;
    o.AddOtlpExporter(e => Configure(e, "/v1/logs"));
}));
var log = loggers.CreateLogger("check");

var counter = meter.CreateCounter<long>("requests");
var hist = meter.CreateHistogram<double>("latency", "ms");
var exp = meter.CreateHistogram<double>("payload", "By");
meter.CreateObservableGauge("queue_depth", () => 7);

using (var root = source.StartActivity("GET /orders", ActivityKind.Server))
{
    root?.SetTag("http.route", "/orders");
    log.LogInformation("handling {Route}", "/orders");
    using (var child = source.StartActivity("SELECT orders", ActivityKind.Client))
    {
        child?.AddEvent(new ActivityEvent("exception"));
        child?.SetStatus(ActivityStatusCode.Error, "connection reset");
        log.LogError("db failed for {Table}", "orders");
    }
    counter.Add(3, new KeyValuePair<string, object?>("route", "/orders"));
    foreach (var v in new[] { 5.0, 12.0, 40.0, 250.0 }) { hist.Record(v); exp.Record(v * 100); }
}
// The providers flush when disposed at the end of Main.
return 0;
