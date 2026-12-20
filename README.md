# otelship

Lightweight, embeddable OpenTelemetry exporters for Go.

**otelship** is an independent library for sending telemetry directly from Go
applications to storage backends, without requiring an OpenTelemetry Collector.
The first exporter targets Azure Data Explorer (ADX), also known as Kusto.
It uses the standard OpenTelemetry Logs SDK rather than introducing a new logging API.

## Features

- Direct ADX ingestion from any OpenTelemetry log source, including Go's `log/slog`.
- A fixed table schema compatible with the Azure Data Explorer exporter in
  OpenTelemetry Collector Contrib.
- Structured resource and record attributes, with nested maps and arrays stored in
  native ADX `dynamic` columns.
- Queued, managed streaming, and streaming-only ingestion.
- Default Azure credentials or a supplied Azure token credential.
- Standard SDK batching, multiple independent exporters, flush and shutdown.
- Optional backend-independent configuration helpers for slog.
- No automatic table creation or alteration at runtime.

The first version implements **logs** only. Metrics and traces can be added as
separate OpenTelemetry exporters in the future; trace IDs and span IDs in logs
already support correlation with telemetry emitted elsewhere.

## Architecture

```mermaid
flowchart TD
    APP["Application (log/slog)"] --> BRIDGE["Official otelslog handler"]
    BRIDGE --> PROVIDER["OpenTelemetry LoggerProvider"]
    PROVIDER --> BATCH1["SDK BatchProcessor"]
    PROVIDER --> BATCH2["SDK BatchProcessor (optional)"]
    BATCH1 --> ADX["otelship/exporters/adx"]
    BATCH2 --> OTHER["Any SDK log exporter"]
    ADX --> DB["Azure Data Explorer"]
    OTHER --> COLLECTOR["OTLP Collector / other destination"]
```

The OpenTelemetry SDK owns the queue, batching, resource metadata and trace context.
The ADX exporter receives batches of SDK records and submits newline-delimited JSON
using the Azure Kusto Go SDK. The optional `logging` package wires these pieces
together; you can also use the exporter directly with your own provider.

## Requirements

- Go 1.25 or newer.
- An Azure Data Explorer cluster, database and table.
- An Azure identity authorized to ingest into the destination table.

## Installation

Once the repository is published:

```sh
go get github.com/mfmayer/otelship/exporters/adx
go get github.com/mfmayer/otelship/logging
```

For local development, run commands from the module root.

## Provision ADX

In the destination database, execute the management commands in
[`exporters/adx/schema.kql`](exporters/adx/schema.kql) separately using an identity
with the necessary management permissions. The runtime exporter only needs the
permissions required for ingestion. For managed or streaming mode, enable
streaming ingestion at the cluster level and on the target table.

The default table is `OTELLogs`:

| Column | ADX type | Description |
| --- | --- | --- |
| Timestamp | datetime | Event timestamp; falls back to ObservedTimestamp when missing |
| ObservedTimestamp | datetime | Time the SDK observed the record |
| TraceID | string | W3C trace ID in hexadecimal or empty |
| SpanID | string | W3C span ID in hexadecimal or empty |
| SeverityText | string | Original severity label |
| SeverityNumber | int | OpenTelemetry numeric severity |
| Body | string | Log message or structured body serialized as JSON |
| ResourceAttributes | dynamic | Source identity and other resource attributes |
| LogsAttributes | dynamic | Log attributes, scope metadata, and event name |

The schema matches the existing [Collector ADX exporter](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/azuredataexplorerexporter).
In particular, column casing matters. You can use the same table with that exporter
and otelship. The optional named mapping in the script uses explicit JSON paths;
otherwise ADX's identity mapping is used. Change the table name consistently in the
script and the configuration if needed.

No new column is needed when new record attributes appear.

## Quick start

```go
package main

import (
    "context"
    "log"
    "log/slog"
    "time"

    "github.com/mfmayer/otelship/exporters/adx"
    "github.com/mfmayer/otelship/logging"
    sdklog "go.opentelemetry.io/otel/sdk/log"
)

func main() {
    ctx := context.Background()

    exporter, err := adx.New(ctx, adx.Config{
        ClusterURL:  "https://mycluster.kusto.windows.net",
        Database:    "oteldb",
        Table:       "OTELLogs",
        MappingName: "OTELLogsMapping",
        Mode:        adx.Queued,
    })
    if err != nil {
        log.Fatal(err)
    }

    telemetry, err := logging.New(logging.Config{
        ServiceName:    "order-service",
        ServiceVersion: "1.0.0",
        Exporters:      []sdklog.Exporter{exporter},
    })
    if err != nil {
        _ = exporter.Shutdown(ctx)
        log.Fatal(err)
    }

    logger := telemetry.Logger("order.processor")
    slog.SetDefault(logger) // Optional; no global state is changed by otelship.

    slog.InfoContext(ctx, "Order completed",
        "otel.event.name", "order.completed",
        "order_id", "4711",
        "duration_ms", 42,
        slog.Group("customer", "id", "123", "country", "DE"),
    )

    shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    if err := telemetry.Shutdown(shutdownCtx); err != nil {
        log.Fatal(err)
    }
}
```

A runnable version is provided in [examples/basic](examples/basic/main.go).

```sh
export ADX_CLUSTER_URL="https://mycluster.kusto.windows.net"
export ADX_DATABASE="oteldb"
export ADX_TABLE="OTELLogs"
export ADX_MAPPING_NAME="OTELLogsMapping"
# Optional: ADX_INGESTION_MODE=queued|managed|streaming
go run ./examples/basic
```

### Resource, scope and event

- **Resource** identifies the emitting application or service instance. Specify
  service name, version and any extra resource attributes when creating the provider.
- **Scope** identifies a logical module, package or component. Pass its name to
  `telemetry.Logger("order.processor")`; it is stored as `LogsAttributes["scope.name"]`.
- **Event** identifies a stable machine-readable event type. Use the root-level
  attribute `otel.event.name`. The convenience setup promotes a string value
  to the SDK's EventName field and retains the original attribute. Native SDK
  event names are also mapped by the ADX exporter. Scope metadata and a native event
  name take precedence over conflicting attribute keys.

Use a request context containing an OpenTelemetry span with
`logger.InfoContext(ctx, ...)` to populate TraceID and SpanID. Simply using a
background context does not create a trace.

Example KQL:

```kusto
OTELLogs
| where Timestamp > ago(1h)
| where tostring(ResourceAttributes["service.name"]) == "order-service"
| where tostring(LogsAttributes["scope.name"]) == "order.processor"
| where tostring(LogsAttributes["otel.event.name"]) == "order.completed"
| summarize AvgDurationMs = avg(todouble(LogsAttributes.duration_ms))
```

## Authentication

By default, the Kusto client uses Azure DefaultAzureCredential. For local
development, an authenticated Azure CLI session can be used when supported by
that credential chain. Deployments can use managed identity, workload identity,
or service principal credentials configured through the standard Azure
Identity environment variables.

You may also supply your own `azcore.TokenCredential` via `adx.Config.Credential`
(e.g. a user-assigned managed identity credential). Do not embed secrets in
source code. Client creation is not a guarantee of table access; ingestion can
still fail when the first batch is submitted.

## Use the exporter without the helper package

`adx.Exporter` implements `go.opentelemetry.io/otel/sdk/log.Exporter`.
It can therefore be used with an existing OpenTelemetry provider:

```go
// exporter is an initialized *adx.Exporter.
provider := sdklog.NewLoggerProvider(
    sdklog.WithProcessor(sdklog.NewBatchProcessor(exporter)),
)
logger := otelslog.NewLogger("my.component",
    otelslog.WithLoggerProvider(provider),
)
```

See the [SDK documentation](https://pkg.go.dev/go.opentelemetry.io/otel/sdk/log)
and [otelslog documentation](https://pkg.go.dev/go.opentelemetry.io/contrib/bridges/otelslog).
The application owns the provider and must shut it down.

## Additional backends

Pass any other compatible SDK log exporter alongside the ADX exporter:

```go
// Both exporters have been initialized by the application.
telemetry, err := logging.New(logging.Config{
    ServiceName: "order-service",
    Exporters:   []sdklog.Exporter{adxExporter, otlpExporter},
})
```

For example, the official [OTLP HTTP log exporter](https://pkg.go.dev/go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp) can send logs to an OpenTelemetry
Collector instead of, or in addition to, ADX:

```go
// Import go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp.
otlpExporter, err := otlploghttp.New(ctx,
    otlploghttp.WithEndpointURL("http://localhost:4318/v1/logs"),
)
// Handle err before registering otlpExporter.
```

Add the OTLP exporter dependency to your application as needed, and keep its
version compatible with the OpenTelemetry SDK you use. Each exporter gets its own
BatchProcessor. SDK exporter interfaces are the extension point, so no additional
otelship-specific backend interface is required. If the Collector also exports to
the same ADX table, using both paths simultaneously can intentionally or
unintentionally create duplicate log rows.

## Configuration

### ADX

| Setting | Default | Description |
| --- | --- | --- |
| ClusterURL | required | HTTPS cluster endpoint |
| Database | required | Destination database |
| Table | OTELLogs | Pre-existing table |
| MappingName | empty | Optional pre-existing JSON mapping |
| Mode | queued | queued, managed, or streaming |
| Credential | DefaultAzureCredential | Optional explicit Azure token credential |
| Retry.MaxAttempts | 1 | Total attempts including the initial submission |
| Retry.InitialBackoff | 250 ms | Delay before the first additional attempt |
| Retry.MaxBackoff | 5 s | Maximum additional retry delay |

The Kusto SDK may retry independently. Extra exporter-level retries are disabled
by default and can be enabled for explicitly recognized transient failures.
As a retry following an uncertain response may duplicate data, this is not an
exactly-once delivery system.

Queued mode acknowledges submission to ADX rather than successful ingestion or
queryability. Managed mode uses streaming where supported and may fall back to
queued ingestion. Streaming-only mode has service payload limits; tune the SDK
batch size accordingly. For queued and managed fallback ingestion, monitor ADX
ingestion failures separately. The exporter does not poll ingestion status.

### Logging helper

Use `logging.Config.Level` to change the default INFO threshold (including a
dynamic `*slog.LevelVar`), `AddSource` to include source metadata, and
`ResourceAttributes` or `Resource` for additional metadata.

The standard SDK controls queue capacity, export interval, timeout, and batch size:

```go
logging.Config{
    ServiceName: "order-service",
    Exporters:   []sdklog.Exporter{exporter},
    BatchOptions: []sdklog.BatchProcessorOption{
        sdklog.WithMaxQueueSize(8192),
        sdklog.WithExportMaxBatchSize(512),
        sdklog.WithExportInterval(5 * time.Second),
        sdklog.WithExportTimeout(30 * time.Second),
    },
}
```

## Delivery and data model considerations

- Use `Shutdown` with a fresh, bounded context at process exit. `ForceFlush`
  requests delivery of records buffered in the SDK; it does not wait for queued
  ADX data to become queryable.
- The SDK uses bounded in-memory queues. Records may be dropped under sustained
  overload, failed export, abrupt process exit or cancellation. There is no
  persistent spool or exactly-once guarantee in this version. Applications can
  install an OTel error handler to observe export errors; do not route exporter
  errors recursively through the same failing logger.
- OTel record attributes are not arbitrary Go objects: the official slog bridge
  converts supported values and may stringify unsupported types or lose precision
  for unsigned integers outside the signed 64-bit range. Prefer typed slog
  attributes, groups, maps/slices supported by the bridge and `slog.LogValuer`.
  SDK limits on attribute count and length also apply.
- ADX receives native JSON objects, arrays, numbers and booleans. Non-finite
  floating point values are rendered as strings; byte arrays are base64-encoded.
  Non-string OTel bodies are serialized as JSON strings to preserve Collector
  schema compatibility. Empty timestamps are null.
- The exporter does not create or alter tables at runtime.

## Development

```sh
go mod tidy
gofmt -w logging exporters examples
go vet ./...
go test -race -cover ./...
```

The unit tests use in-memory and fake ingestion sinks; they do not require Azure
credentials. The basic example is intended for a live-cluster smoke test after
provisioning. Continuous integration tests Go 1.25 and 1.26.

## License

[MIT](LICENSE).
