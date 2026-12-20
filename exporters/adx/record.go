package adx

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// The names and types match the Collector ADX exporter's OTELLogs schema.
type logRow struct {
	Timestamp          *time.Time
	ObservedTimestamp  *time.Time
	TraceID            string
	SpanID             string
	SeverityText       string
	SeverityNumber     int
	Body               string
	ResourceAttributes map[string]any
	LogsAttributes     map[string]any
}

func encodeBatch(records []sdklog.Record) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	for i := range records {
		row, err := toRow(&records[i])
		if err != nil {
			return nil, fmt.Errorf("adx: convert record %d: %w", i, err)
		}
		if err := enc.Encode(row); err != nil {
			return nil, fmt.Errorf("adx: encode record %d: %w", i, err)
		}
	}
	return buf.Bytes(), nil
}

func toRow(r *sdklog.Record) (logRow, error) {
	timestamp := r.Timestamp()
	if timestamp.IsZero() {
		timestamp = r.ObservedTimestamp()
	}
	row := logRow{
		Timestamp:          timePtr(timestamp),
		ObservedTimestamp:  timePtr(r.ObservedTimestamp()),
		SeverityText:       r.SeverityText(),
		SeverityNumber:     int(r.Severity()),
		ResourceAttributes: make(map[string]any),
		LogsAttributes:     make(map[string]any),
	}

	if id := r.TraceID(); id.IsValid() {
		row.TraceID = id.String()
		if span := r.SpanID(); span.IsValid() {
			row.SpanID = span.String()
		}
	}
	if res := r.Resource(); res != nil {
		for _, kv := range res.Attributes() {
			row.ResourceAttributes[string(kv.Key)] = resourceValue(kv.Value)
		}
	}
	r.WalkAttributes(func(kv otellog.KeyValue) bool {
		row.LogsAttributes[kv.Key] = logValue(kv.Value)
		return true
	})
	// Scope metadata takes precedence over same-named record attributes,
	// matching the Collector ADX exporter's scope.name/scope.version convention.
	scope := r.InstrumentationScope()
	if scope.Name != "" {
		row.LogsAttributes["scope.name"] = scope.Name
	}
	if scope.Version != "" {
		row.LogsAttributes["scope.version"] = scope.Version
	}
	if scope.SchemaURL != "" {
		row.LogsAttributes["scope.schema_url"] = scope.SchemaURL
	}
	if name := r.EventName(); name != "" {
		row.LogsAttributes["otel.event.name"] = name
	}

	// ADX's compatible Body column is a string. Preserve structured bodies
	// as JSON text rather than formatting them with fmt.Sprint.
	body := r.Body()
	switch body.Kind() {
	case otellog.KindEmpty:
	case otellog.KindString:
		row.Body = body.AsString()
	default:
		data, err := json.Marshal(logValue(body))
		if err != nil {
			return logRow{}, err
		}
		row.Body = string(data)
	}
	return row, nil
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	utc := t.UTC()
	return &utc
}

func logValue(v otellog.Value) any {
	switch v.Kind() {
	case otellog.KindEmpty:
		return nil
	case otellog.KindBool:
		return v.AsBool()
	case otellog.KindInt64:
		return v.AsInt64()
	case otellog.KindFloat64:
		return jsonFloat(v.AsFloat64())
	case otellog.KindString:
		return v.AsString()
	case otellog.KindBytes:
		return v.AsBytes() // encoding/json encodes byte slices as base64.
	case otellog.KindSlice:
		values := v.AsSlice()
		out := make([]any, len(values))
		for i, child := range values {
			out[i] = logValue(child)
		}
		return out
	case otellog.KindMap:
		values := v.AsMap()
		out := make(map[string]any, len(values))
		for _, kv := range values {
			out[kv.Key] = logValue(kv.Value)
		}
		return out
	default:
		return v.String()
	}
}

func resourceValue(v attribute.Value) any {
	switch v.Type() {
	case attribute.FLOAT64:
		return jsonFloat(v.AsFloat64())
	case attribute.FLOAT64SLICE:
		values := v.AsFloat64Slice()
		out := make([]any, len(values))
		for i, f := range values {
			out[i] = jsonFloat(f)
		}
		return out
	default:
		return v.AsInterface()
	}
}

// JSON has no representation for non-finite floating point values.
func jsonFloat(v float64) any {
	switch {
	case math.IsNaN(v):
		return "NaN"
	case math.IsInf(v, 1):
		return "Infinity"
	case math.IsInf(v, -1):
		return "-Infinity"
	default:
		return v
	}
}
