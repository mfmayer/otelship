// Package logging provides optional setup helpers for a standard slog logger
// backed by the OpenTelemetry Logs SDK. It is independent of any backend.
package logging

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
)

// Config configures a provider shared by all loggers created by a Runtime.
type Config struct {
	ServiceName        string
	ServiceVersion     string
	ResourceAttributes []attribute.KeyValue
	// Resource is merged with the default OTel resource, then explicit attrs.
	Resource *resource.Resource
	// Exporters must be distinct, non-nil SDK log exporters. The runtime
	// takes ownership of them on successful creation and shuts them down.
	Exporters []sdklog.Exporter
	// BatchOptions are applied to each exporter's independent batch processor.
	BatchOptions []sdklog.BatchProcessorOption
	// Level defaults to INFO. A *slog.LevelVar enables dynamic configuration.
	Level slog.Leveler
	// AddSource includes source metadata if the slog record has a source PC.
	AddSource bool
}

// Runtime owns the provider and all registered batch processors. It does not
// modify the global slog logger or OpenTelemetry provider.
type Runtime struct {
	provider  *sdklog.LoggerProvider
	level     slog.Leveler
	addSource bool
}

// New creates a provider with one independent batch processor per exporter.
// Call Shutdown before the application exits.
func New(c Config) (*Runtime, error) {
	if len(c.Exporters) == 0 {
		return nil, fmt.Errorf("logging: at least one exporter is required")
	}
	for i, exporter := range c.Exporters {
		if isNil(exporter) {
			return nil, fmt.Errorf("logging: exporter %d is nil", i)
		}
		// SDK exporter calls are synchronized per processor, not across
		// processors. Reject duplicate comparable exporter instances.
		for j := 0; j < i; j++ {
			other := c.Exporters[j]
			if reflect.TypeOf(exporter) == reflect.TypeOf(other) &&
				reflect.ValueOf(exporter).Comparable() && exporter == other {
				return nil, fmt.Errorf("logging: duplicate exporter at index %d", i)
			}
		}
	}

	res := resource.Default()
	if c.Resource != nil {
		var err error
		res, err = resource.Merge(res, c.Resource)
		if err != nil {
			return nil, fmt.Errorf("logging: merge resource: %w", err)
		}
	}
	attrs := append([]attribute.KeyValue(nil), c.ResourceAttributes...)
	if c.ServiceName != "" {
		attrs = append(attrs, attribute.String("service.name", c.ServiceName))
	}
	if c.ServiceVersion != "" {
		attrs = append(attrs, attribute.String("service.version", c.ServiceVersion))
	}
	var err error
	res, err = resource.Merge(res, resource.NewSchemaless(attrs...))
	if err != nil {
		return nil, fmt.Errorf("logging: merge resource attributes: %w", err)
	}

	options := []sdklog.LoggerProviderOption{
		sdklog.WithResource(res),
		sdklog.WithProcessor(eventNameProcessor{}),
	}
	for _, exporter := range c.Exporters {
		options = append(options, sdklog.WithProcessor(sdklog.NewBatchProcessor(exporter, c.BatchOptions...)))
	}
	level := c.Level
	if isNil(level) {
		level = slog.LevelInfo
	}
	return &Runtime{
		provider:  sdklog.NewLoggerProvider(options...),
		level:     level,
		addSource: c.AddSource,
	}, nil
}

// Logger returns a standard logger with scope naming the software component.
func (r *Runtime) Logger(scope string) *slog.Logger {
	handler := otelslog.NewHandler(scope,
		otelslog.WithLoggerProvider(r.provider),
		otelslog.WithSource(r.addSource),
	)
	return slog.New(levelHandler{handler: handler, level: r.level})
}

// Provider exposes the standard SDK provider for direct OTel integration.
func (r *Runtime) Provider() *sdklog.LoggerProvider { return r.provider }

// ForceFlush asks all processors to export records already in their queues.
func (r *Runtime) ForceFlush(ctx context.Context) error { return r.provider.ForceFlush(ctx) }

// Shutdown flushes pending records and shuts down all exporters. Use a fresh,
// bounded context rather than a canceled request context.
func (r *Runtime) Shutdown(ctx context.Context) error { return r.provider.Shutdown(ctx) }

func isNil(v any) bool {
	if v == nil {
		return true
	}
	switch x := reflect.ValueOf(v); x.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return x.IsNil()
	default:
		return false
	}
}
