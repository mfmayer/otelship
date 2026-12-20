package logging

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

type memoryExporter struct {
	mu      sync.Mutex
	records []sdklog.Record
	closed  int
}

func (e *memoryExporter) Export(_ context.Context, records []sdklog.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i := range records {
		e.records = append(e.records, records[i].Clone())
	}
	return nil
}

func (e *memoryExporter) ForceFlush(context.Context) error { return nil }

func (e *memoryExporter) Shutdown(context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed++
	return nil
}

func TestRuntimeFanout(t *testing.T) {
	a, b := &memoryExporter{}, &memoryExporter{}
	var level slog.LevelVar
	level.Set(slog.LevelInfo)
	runtime, err := New(Config{
		ServiceName:        "orders",
		ServiceVersion:     "1.2",
		Level:              &level,
		ResourceAttributes: []attribute.KeyValue{attribute.String("deployment.environment.name", "test")},
		Exporters:          []sdklog.Exporter{a, b},
		BatchOptions:       []sdklog.BatchProcessorOption{sdklog.WithExportInterval(time.Hour)},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	logger := runtime.Logger("order.processor").With("shared", true)
	logger.Debug("filtered")
	logger.InfoContext(ctx, "completed", "otel.event.name", "order.completed", "order", 42)
	level.Set(slog.LevelDebug)
	logger.WithGroup("nested").DebugContext(ctx, "debug", "state", "ready")
	if err := runtime.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	for _, exporter := range []*memoryExporter{a, b} {
		exporter.mu.Lock()
		if len(exporter.records) != 2 || exporter.closed != 1 {
			t.Errorf("records=%d closed=%d", len(exporter.records), exporter.closed)
			exporter.mu.Unlock()
			continue
		}
		r := exporter.records[0]
		if r.EventName() != "order.completed" || r.Body().AsString() != "completed" ||
			r.InstrumentationScope().Name != "order.processor" {
			t.Errorf("unexpected record: event=%q body=%v scope=%q", r.EventName(), r.Body(), r.InstrumentationScope().Name)
		}
		attrs := r.Resource().Set()
		if value, ok := attrs.Value("service.name"); !ok || value.AsString() != "orders" {
			t.Errorf("resource identity missing: %v", attrs)
		}
		var event, shared bool
		r.WalkAttributes(func(kv otellog.KeyValue) bool {
			switch kv.Key {
			case "otel.event.name":
				event = kv.Value.AsString() == "order.completed"
			case "shared":
				shared = kv.Value.AsBool()
			}
			return true
		})
		if !event || !shared {
			t.Error("original attributes not preserved")
		}
		if exporter.records[1].Severity() != otellog.SeverityDebug {
			t.Errorf("unexpected debug severity: %v", exporter.records[1].Severity())
		}
		exporter.mu.Unlock()
	}
}

func TestInvalidConfig(t *testing.T) {
	a := &memoryExporter{}
	var nilExporter *memoryExporter
	for _, c := range []Config{
		{},
		{Exporters: []sdklog.Exporter{nil}},
		{Exporters: []sdklog.Exporter{nilExporter}},
		{Exporters: []sdklog.Exporter{a, a}},
	} {
		if _, err := New(c); err == nil {
			t.Error("expected invalid config")
		}
	}
}
