// The basic example sends a structured log directly to a pre-provisioned ADX
// table. Run with ADX_CLUSTER_URL and ADX_DATABASE set.
package main

import (
	"context"
	"log"
	"log/slog"
	"os"
	"time"

	"github.com/mfmayer/otelship/exporters/adx"
	"github.com/mfmayer/otelship/logging"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

func main() {
	ctx := context.Background()
	exporter, err := adx.New(ctx, adx.Config{
		ClusterURL:  os.Getenv("ADX_CLUSTER_URL"),
		Database:    os.Getenv("ADX_DATABASE"),
		Table:       os.Getenv("ADX_TABLE"),
		MappingName: os.Getenv("ADX_MAPPING_NAME"),
		Mode:        adx.IngestionMode(os.Getenv("ADX_INGESTION_MODE")),
	})
	if err != nil {
		log.Fatal(err)
	}
	runtime, err := logging.New(logging.Config{
		ServiceName:    "order-service",
		ServiceVersion: "1.0.0",
		Exporters:      []sdklog.Exporter{exporter},
	})
	if err != nil {
		_ = exporter.Shutdown(ctx)
		log.Fatal(err)
	}

	logger := runtime.Logger("order.processor")
	logger.InfoContext(ctx, "Order completed",
		"otel.event.name", "order.completed",
		"order_id", "4711",
		"duration_ms", 42,
		slog.Group("customer", "id", "123", "country", "DE"),
	)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := runtime.Shutdown(shutdownCtx); err != nil {
		log.Fatal(err)
	}
}
