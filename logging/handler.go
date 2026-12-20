package logging

import (
	"context"
	"log/slog"

	otellog "go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// levelHandler filters before conversion and preserves the filter when
// slog derives loggers with attributes or groups.
type levelHandler struct {
	handler slog.Handler
	level   slog.Leveler
}

func (h levelHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= h.level.Level() && h.handler.Enabled(ctx, level)
}

func (h levelHandler) Handle(ctx context.Context, record slog.Record) error {
	return h.handler.Handle(ctx, record)
}

func (h levelHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return levelHandler{handler: h.handler.WithAttrs(attrs), level: h.level}
}

func (h levelHandler) WithGroup(name string) slog.Handler {
	return levelHandler{handler: h.handler.WithGroup(name), level: h.level}
}

// eventNameProcessor recognizes the common OTel bridge convention. It retains
// the attribute so backends that do not export the EventName field still have it.
type eventNameProcessor struct{}

func (eventNameProcessor) Enabled(context.Context, sdklog.EnabledParameters) bool { return false }

func (eventNameProcessor) OnEmit(_ context.Context, r *sdklog.Record) error {
	if r.EventName() != "" {
		return nil
	}
	r.WalkAttributes(func(kv otellog.KeyValue) bool {
		if kv.Key == "otel.event.name" && kv.Value.Kind() == otellog.KindString {
			r.SetEventName(kv.Value.AsString())
			return false
		}
		return true
	})
	return nil
}

func (eventNameProcessor) Shutdown(context.Context) error   { return nil }
func (eventNameProcessor) ForceFlush(context.Context) error { return nil }
