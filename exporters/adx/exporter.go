package adx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Azure/azure-kusto-go/azkustodata"
	"github.com/Azure/azure-kusto-go/azkustoingest"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// Exporter implements the OpenTelemetry Logs SDK exporter interface.
// The SDK owns the queue and batching; Exporter submits batches synchronously.
type Exporter struct {
	sink   batchSink
	retry  RetryConfig
	gate   chan struct{}
	closed bool
}

var _ sdklog.Exporter = (*Exporter)(nil)

type batchSink interface {
	submit(context.Context, []byte) error
	close() error
}

type kustoSink struct {
	ingestor azkustoingest.Ingestor
	options  []azkustoingest.FileOption
}

func (s *kustoSink) submit(ctx context.Context, data []byte) error {
	// FromReader returns after submission. When queued ingestion is used,
	// success acknowledges the handoff, not final table availability.
	_, err := s.ingestor.FromReader(ctx, bytes.NewReader(data), s.options...)
	return err
}

func (s *kustoSink) close() error { return s.ingestor.Close() }

// New creates a log exporter using the configured Kusto client. The
// destination table and optional mapping must already exist.
func New(ctx context.Context, config Config) (*Exporter, error) {
	c, err := config.validated()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	builder := azkustodata.NewConnectionStringBuilder(c.ClusterURL)
	if c.Credential != nil {
		builder = builder.WithTokenCredential(c.Credential)
	} else {
		builder = builder.WithDefaultAzureCredential()
	}
	options := []azkustoingest.Option{
		azkustoingest.WithDefaultDatabase(c.Database),
		azkustoingest.WithDefaultTable(c.Table),
	}
	var ingestor azkustoingest.Ingestor
	switch c.Mode {
	case Queued:
		ingestor, err = azkustoingest.New(builder, options...)
	case Managed:
		ingestor, err = azkustoingest.NewManaged(builder, options...)
	case Streaming:
		ingestor, err = azkustoingest.NewStreaming(builder, options...)
	}
	if err != nil {
		return nil, fmt.Errorf("adx: create %s client: %w", c.Mode, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, ingestor.Close())
	}

	fileOptions := []azkustoingest.FileOption{
		azkustoingest.FileFormat(azkustoingest.JSON),
	}
	if c.MappingName != "" {
		fileOptions = append(fileOptions, azkustoingest.IngestionMappingRef(c.MappingName, azkustoingest.JSON))
	}
	return newExporter(&kustoSink{ingestor: ingestor, options: fileOptions}, c.Retry), nil
}

func newExporter(sink batchSink, retry RetryConfig) *Exporter {
	return &Exporter{sink: sink, retry: retry, gate: make(chan struct{}, 1)}
}

func (e *Exporter) acquire(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case e.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			e.release()
			return err
		}
		return nil
	}
}

func (e *Exporter) release() { <-e.gate }

// Export encodes one newline-delimited JSON object per record and submits the
// batch to ADX. It never retains or mutates the SDK's records.
func (e *Exporter) Export(ctx context.Context, records []sdklog.Record) error {
	if err := e.acquire(ctx); err != nil {
		return err
	}
	defer e.release()
	if e.closed || len(records) == 0 {
		return nil
	}

	payload, err := encodeBatch(records)
	if err != nil {
		return err
	}
	delay := e.retry.InitialBackoff
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err = e.sink.submit(ctx, payload)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt >= e.retry.MaxAttempts || !retryable(err) {
			return fmt.Errorf("adx: submit log batch (attempt %d): %w", attempt, err)
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if delay >= e.retry.MaxBackoff/2 {
			delay = e.retry.MaxBackoff
		} else {
			delay *= 2
		}
	}
}

// Only explicit transient ingestion statuses and common retryable HTTP
// responses are retried. Other failures are surfaced to the SDK error handler.
func retryable(err error) bool {
	if azkustoingest.IsRetryable(err) {
		return true
	}
	var response *azcore.ResponseError
	if errors.As(err, &response) {
		switch response.StatusCode {
		case 429, 500, 502, 503, 504:
			return true
		}
	}
	return false
}

// ForceFlush waits for an in-progress submission. There is no exporter-side
// queue; it does not wait for queued ADX jobs to become queryable.
func (e *Exporter) ForceFlush(ctx context.Context) error {
	if err := e.acquire(ctx); err != nil {
		return err
	}
	e.release()
	return nil
}

// Shutdown releases the Kusto client after in-progress submissions complete.
// Subsequent calls are no-ops. The Kusto client's Close method has no context.
func (e *Exporter) Shutdown(ctx context.Context) error {
	if err := e.acquire(ctx); err != nil {
		return err
	}
	defer e.release()
	if e.closed {
		return nil
	}
	e.closed = true
	if err := e.sink.close(); err != nil {
		return fmt.Errorf("adx: close client: %w", err)
	}
	return ctx.Err()
}
