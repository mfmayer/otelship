// Package adx exports OpenTelemetry log records directly to Azure Data Explorer.
package adx

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

// IngestionMode selects the Kusto ingestion client.
type IngestionMode string

const (
	// Queued submits batches for asynchronous ingestion.
	Queued IngestionMode = "queued"
	// Managed streams eligible batches and can fall back to queued ingestion.
	Managed IngestionMode = "managed"
	// Streaming uses streaming ingestion without fallback.
	Streaming IngestionMode = "streaming"
)

// RetryConfig controls additional exporter-level retries. The underlying SDK
// may also retry requests. Repeated submissions can result in duplicate rows.
type RetryConfig struct {
	// MaxAttempts includes the initial attempt. Zero means one attempt.
	MaxAttempts int
	// InitialBackoff defaults to 250 milliseconds.
	InitialBackoff time.Duration
	// MaxBackoff defaults to five seconds.
	MaxBackoff time.Duration
}

// Config describes a pre-provisioned ADX destination. No schema management
// commands are issued by the exporter.
type Config struct {
	ClusterURL string
	Database   string
	// Table defaults to OTELLogs.
	Table string
	// MappingName is an optional existing JSON ingestion mapping.
	MappingName string
	// Mode defaults to Queued.
	Mode IngestionMode
	// Credential overrides DefaultAzureCredential when provided.
	Credential azcore.TokenCredential
	Retry      RetryConfig
}

func (c Config) validated() (Config, error) {
	c.ClusterURL = strings.TrimSpace(c.ClusterURL)
	c.Database = strings.TrimSpace(c.Database)
	c.Table = strings.TrimSpace(c.Table)
	c.MappingName = strings.TrimSpace(c.MappingName)

	u, err := url.Parse(c.ClusterURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return Config{}, fmt.Errorf("adx: ClusterURL must be an HTTPS cluster endpoint without credentials, path, query or fragment")
	}
	c.ClusterURL = strings.TrimSuffix(c.ClusterURL, "/")
	if c.Database == "" {
		return Config{}, fmt.Errorf("adx: Database is required")
	}
	if c.Table == "" {
		c.Table = "OTELLogs"
	}
	if c.Mode == "" {
		c.Mode = Queued
	}
	switch c.Mode {
	case Queued, Managed, Streaming:
	default:
		return Config{}, fmt.Errorf("adx: unsupported ingestion mode %q", c.Mode)
	}

	r := &c.Retry
	if r.MaxAttempts < 0 || r.InitialBackoff < 0 || r.MaxBackoff < 0 {
		return Config{}, fmt.Errorf("adx: retry settings must not be negative")
	}
	if r.MaxAttempts == 0 {
		r.MaxAttempts = 1
	}
	if r.InitialBackoff == 0 {
		r.InitialBackoff = 250 * time.Millisecond
	}
	if r.MaxBackoff == 0 {
		r.MaxBackoff = 5 * time.Second
	}
	if r.MaxBackoff < r.InitialBackoff {
		return Config{}, fmt.Errorf("adx: MaxBackoff must be at least InitialBackoff")
	}
	return c, nil
}
