package adx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/trace"
	"log/slog"
)

type fakeSink struct {
	payloads [][]byte
	failures []error
	closed   int
}

func (s *fakeSink) submit(_ context.Context, payload []byte) error {
	s.payloads = append(s.payloads, bytes.Clone(payload))
	if len(s.failures) == 0 {
		return nil
	}
	err := s.failures[0]
	s.failures = s.failures[1:]
	return err
}

func (s *fakeSink) close() error {
	s.closed++
	return nil
}

func testExporter(s batchSink) *Exporter {
	return newExporter(s, RetryConfig{
		MaxAttempts: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond,
	})
}

func TestExportThroughSDK(t *testing.T) {
	sink := &fakeSink{}
	exporter := testExporter(sink)
	provider := sdklog.NewLoggerProvider(
		sdklog.WithResource(resource.NewSchemaless(
			attribute.String("service.name", "orders"),
			attribute.Int64("resource.count", 7),
			attribute.Float64Slice("special", []float64{math.Inf(1), math.NaN(), 1.5}),
		)),
		sdklog.WithProcessor(sdklog.NewSimpleProcessor(exporter)),
	)
	ctx := tracedContext(t)
	logger := otelslog.NewLogger("order.processor",
		otelslog.WithLoggerProvider(provider),
		otelslog.WithVersion("2.0"),
	).With("region", "eu")
	logger.InfoContext(ctx, "Order complete",
		"otel.event.name", "order.completed",
		"order_id", "4711",
		"ready", true,
		"duration_ms", int64(9007199254740993),
		slog.Group("customer", "id", "123", "country", "DE"),
		slog.Any("items", []string{"a", "b"}),
		slog.Any("metadata", map[string]any{"enabled": true, "retry": 3}),
		"scope.name", "ignored collision",
	)
	if err := provider.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(sink.payloads) != 1 || sink.closed != 1 {
		t.Fatalf("batches=%d closes=%d", len(sink.payloads), sink.closed)
	}
	var row logRow
	if err := json.Unmarshal(sink.payloads[0], &row); err != nil {
		t.Fatal(err)
	}
	if row.Body != "Order complete" || row.SeverityNumber != 9 || row.SeverityText != "INFO" {
		t.Fatalf("unexpected body or severity: %+v", row)
	}
	if row.Timestamp == nil || row.ObservedTimestamp == nil {
		t.Fatal("timestamps must be present")
	}
	if row.TraceID != "a0892f3577b34da6a3ce929d0e0e4736" || row.SpanID != "f03067aa0ba902b7" {
		t.Fatalf("wrong trace identifiers: %s %s", row.TraceID, row.SpanID)
	}
	if row.ResourceAttributes["service.name"] != "orders" ||
		row.ResourceAttributes["resource.count"] != float64(7) ||
		!reflect.DeepEqual(row.ResourceAttributes["special"], []any{"Infinity", "NaN", 1.5}) {
		t.Fatalf("resource not preserved: %#v", row.ResourceAttributes)
	}
	attrs := row.LogsAttributes
	for key, want := range map[string]any{
		"scope.name": "order.processor", "scope.version": "2.0",
		"otel.event.name": "order.completed", "order_id": "4711",
		"ready": true, "region": "eu",
		"customer": map[string]any{"id": "123", "country": "DE"},
		"items":    []any{"a", "b"},
		"metadata": map[string]any{"enabled": true, "retry": float64(3)},
	} {
		if !reflect.DeepEqual(attrs[key], want) {
			t.Errorf("attribute %s: got %#v, want %#v", key, attrs[key], want)
		}
	}
	// The JSON decoder's generic float64 representation can lose precision;
	// the serialized payload itself must retain the full integer.
	if !bytes.Contains(sink.payloads[0], []byte(`"duration_ms":9007199254740993`)) {
		t.Fatal("int64 precision lost in encoding")
	}
}

func tracedContext(t *testing.T) context.Context {
	t.Helper()
	id, err := trace.TraceIDFromHex("a0892f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatal(err)
	}
	span, err := trace.SpanIDFromHex("f03067aa0ba902b7")
	if err != nil {
		t.Fatal(err)
	}
	return trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: id, SpanID: span, TraceFlags: trace.FlagsSampled,
	}))
}

func TestStructuredBodyAndNativeEvent(t *testing.T) {
	sink := &fakeSink{}
	ex := testExporter(sink)
	provider := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(ex)))
	var record otellog.Record
	record.SetEventName("native.event")
	record.SetBody(otellog.MapValue(otellog.Int("count", 4), otellog.Bytes("data", []byte{1, 2})))
	record.AddAttributes(otellog.Float64("infinite", math.Inf(-1)), otellog.Empty("empty"))
	provider.Logger("test").Emit(context.Background(), record)
	if err := provider.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	var row logRow
	if err := json.Unmarshal(sink.payloads[0], &row); err != nil {
		t.Fatal(err)
	}
	if row.Body != `{"count":4,"data":"AQI="}` {
		t.Fatalf("structured body = %s", row.Body)
	}
	if row.LogsAttributes["otel.event.name"] != "native.event" ||
		row.LogsAttributes["infinite"] != "-Infinity" || row.LogsAttributes["empty"] != nil {
		t.Fatalf("attributes = %#v", row.LogsAttributes)
	}
	if row.TraceID != "" || row.SpanID != "" || row.Timestamp == nil || row.ObservedTimestamp == nil {
		t.Fatalf("unexpected trace or timestamps: %+v", row)
	}
}

func TestBatchRetryAndLifecycle(t *testing.T) {
	ctx := context.Background()
	sink := &fakeSink{failures: []error{&azcore.ResponseError{StatusCode: 429}}}
	ex := testExporter(sink)
	records := make([]sdklog.Record, 2)
	records[0].SetBody(otellog.StringValue("first\nline"))
	records[1].SetBody(otellog.StringValue("second"))
	if err := ex.Export(ctx, records); err != nil {
		t.Fatal(err)
	}
	if len(sink.payloads) != 2 || !bytes.Equal(sink.payloads[0], sink.payloads[1]) {
		t.Fatal("retry must submit the identical payload")
	}
	lines := bytes.Split(bytes.TrimSpace(sink.payloads[0]), []byte("\n"))
	if len(lines) != 2 || !json.Valid(lines[0]) || !json.Valid(lines[1]) {
		t.Fatalf("expected two JSON lines: %q", sink.payloads[0])
	}
	if err := ex.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ex.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ex.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ex.Export(ctx, records); err != nil {
		t.Fatal(err)
	}
	if sink.closed != 1 || len(sink.payloads) != 2 {
		t.Fatalf("invalid post-shutdown behavior: %+v", sink)
	}
}

func TestPermanentErrorAndCancellation(t *testing.T) {
	errPermanent := &azcore.ResponseError{StatusCode: 400}
	s := &fakeSink{failures: []error{errPermanent}}
	ex := testExporter(s)
	records := make([]sdklog.Record, 1)
	if err := ex.Export(context.Background(), records); !errors.Is(err, errPermanent) {
		t.Fatalf("expected original error, got %v", err)
	}
	if len(s.payloads) != 1 {
		t.Fatal("permanent failure was retried")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ex.Export(ctx, records); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if len(s.payloads) != 1 {
		t.Fatal("canceled export submitted data")
	}
}

func TestConfig(t *testing.T) {
	c, err := (Config{ClusterURL: "https://cluster.kusto.windows.net/", Database: "logs"}).validated()
	if err != nil {
		t.Fatal(err)
	}
	if c.Mode != Queued || c.Table != "OTELLogs" || c.Retry.MaxAttempts != 1 ||
		c.ClusterURL != "https://cluster.kusto.windows.net" {
		t.Fatalf("wrong defaults: %+v", c)
	}
	for _, cfg := range []Config{
		{},
		{ClusterURL: "http://cluster", Database: "logs"},
		{ClusterURL: "https://secret@cluster", Database: "logs"},
		{ClusterURL: "https://cluster/other", Database: "logs"},
		{ClusterURL: "https://cluster", Database: "logs", Mode: "wrong"},
		{ClusterURL: "https://cluster", Database: "logs", Retry: RetryConfig{MaxAttempts: -1}},
		{ClusterURL: "https://cluster", Database: "logs", Retry: RetryConfig{InitialBackoff: time.Second, MaxBackoff: time.Millisecond}},
	} {
		if _, err := cfg.validated(); err == nil {
			t.Errorf("expected invalid config: %+v", cfg)
		}
	}
}
