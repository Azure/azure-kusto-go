// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"context"
	"io"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

// IngestClient defines the interface for ingesting data into Kusto.
//
// FromFile accepts a local path or an existing blob URI; FromReader accepts an
// io.Reader. Set database and table using client defaults or per-call options.
//
// To track the result, set IngestRequestProperties.EnableTracking to true,
// then use GetOperationSummary and GetOperationDetails. Queued and managed
// clients also implement OperationPoller to wait for completion.
type IngestClient interface {
	io.Closer

	// FromFile ingests a local file or blob URI. SDK-opened handles are closed
	// when the call returns, including on failure.
	FromFile(ctx context.Context, path string, options ...FileOption) (*ingestoptions.ExtendedIngestResponse, error)

	// FromReader ingests a reader, which remains caller-owned and open by default.
	// WithLeaveOpen(false) closes it when ingestion finishes, or earlier to unblock
	// cancellation or upload failure. Close must unblock Read to interrupt it.
	// Nil and typed-nil readers return a permanent SDK argument error.
	FromReader(ctx context.Context, reader io.Reader, options ...FileOption) (*ingestoptions.ExtendedIngestResponse, error)

	// GetOperationSummary returns a summary of the ingestion operation.
	// Requires EnableTracking to be true in IngestRequestProperties.
	// A nil operation returns a permanent SDK argument error.
	GetOperationSummary(ctx context.Context, op *IngestionOperation) (*OperationStatus, error)

	// GetOperationDetails returns detailed status of the ingestion operation.
	// Requires EnableTracking to be true in IngestRequestProperties.
	// A nil operation returns a permanent SDK argument error.
	GetOperationDetails(ctx context.Context, op *IngestionOperation) (*StatusResponse, error)
}

// MultiIngestClient extends IngestClient with multi-source ingestion.
type MultiIngestClient interface {
	IngestClient

	// IngestBlobs ingests data from multiple blob sources.
	// Empty lists and nil entries return a permanent SDK argument error.
	IngestBlobs(ctx context.Context, sources []*ingestoptions.BlobSource, options ...FileOption) (*ingestoptions.ExtendedIngestResponse, error)

	// MaxSourcesPerMultiIngest returns the maximum number of sources per multi-ingest call.
	MaxSourcesPerMultiIngest(ctx context.Context) (int, error)
}

// IngestionOperation represents a tracked ingestion operation.
type IngestionOperation struct {
	Database    string
	Table       string
	OperationID string
	IngestKind  ingestoptions.IngestKind
}

// OperationStatus contains summary status counts for an ingestion operation.
type OperationStatus struct {
	Succeeded  int64 `json:"succeeded"`
	Failed     int64 `json:"failed"`
	InProgress int64 `json:"inProgress"`
	Canceled   int64 `json:"canceled"`
}

// StatusResponse contains detailed status information for an ingestion operation.
type StatusResponse struct {
	Status  *OperationStatus `json:"status,omitempty"`
	Details []BlobStatus     `json:"details,omitempty"`
}

// BlobStatus contains the status of a single blob in an ingestion operation.
type BlobStatus struct {
	BlobPath      string `json:"blobPath,omitempty"`
	Status        string `json:"status,omitempty"`
	SourceID      string `json:"sourceId,omitempty"`
	ErrorCode     string `json:"errorCode,omitempty"`
	Message       string `json:"message,omitempty"`
	FailureStatus string `json:"failureStatus,omitempty"`
	Details       string `json:"details,omitempty"`
}
