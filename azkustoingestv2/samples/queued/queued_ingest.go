// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// This sample demonstrates queued ingestion from blob storage with status tracking.
// Queued ingestion is suitable for high-volume, batch data loading scenarios.
//
// Usage:
//
//	export KUSTO_DM_ENDPOINT="https://ingest-mycluster.kusto.windows.net"
//	export KUSTO_DATABASE="mydb"
//	export KUSTO_TABLE="mytable"
//	export KUSTO_TOKEN="eyJ0eX..."
//	export BLOB_URL="https://storage.blob.core.windows.net/container/data.json?sas=..."
//	export BLOB_URL_2="https://storage.blob.core.windows.net/container/other-data.json?sas=..."
//	go run queued_ingest.go
//
// BLOB_URL and BLOB_URL_2 must identify different blobs, not just different queries.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingestv2"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

func main() {
	dmEndpoint := mustEnv("KUSTO_DM_ENDPOINT")
	database := mustEnv("KUSTO_DATABASE")
	table := mustEnv("KUSTO_TABLE")
	token := mustEnv("KUSTO_TOKEN")
	blobURL := mustEnv("BLOB_URL")
	blobURL2 := mustEnv("BLOB_URL_2")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Create queued client pointing to the DM (Data Management) endpoint
	client, err := azkustoingestv2.NewQueuedClient(
		dmEndpoint,
		azkustoingestv2.WithTokenProvider(staticTokenProvider(token)),
	)
	if err != nil {
		log.Fatalf("Failed to create queued client (%T)", err)
	}
	defer client.Close()

	// --- Example 1: Ingest a single blob with status tracking ---
	fmt.Println("=== Example 1: Queued ingestion from blob with tracking ===")
	if err := ingestBlobWithTracking(ctx, client, database, table, blobURL); err != nil {
		if ctx.Err() != nil {
			fmt.Printf("  Stopped waiting for ingestion: %v. Its final status is unknown; do not resubmit without checking.\n", ctx.Err())
			return
		}
		log.Fatalf("Queued ingestion failed (%T)", err)
	}

	// --- Example 2: Ingest multiple blobs in one request ---
	fmt.Println("\n=== Example 2: Multi-blob queued ingestion ===")
	ingestMultipleBlobs(ctx, client, database, table, blobURL, blobURL2)

	fmt.Println("\nAll queued ingestion operations completed!")
}

func ingestBlobWithTracking(ctx context.Context, client *azkustoingestv2.QueuedIngestClient, database, table, blobURL string) error {
	resp, err := client.FromFile(ctx, blobURL,
		azkustoingestv2.Database(database),
		azkustoingestv2.Table(table),
		azkustoingestv2.IngestionMappingRef("Logs_mapping", azkustoingestv2.JSON),
		azkustoingestv2.FlushImmediately(),
		azkustoingestv2.EnableTracking(),
	)
	if err != nil {
		return err
	}

	fmt.Printf("  Submitted! OperationID=%s\n", resp.Response.OperationID)

	// Poll for status
	op := &azkustoingestv2.IngestionOperation{
		Database:    database,
		Table:       table,
		OperationID: resp.Response.OperationID,
		IngestKind:  resp.Kind,
	}

	fmt.Println("  Polling for status...")
	return pollIngestionStatus(ctx, func(ctx context.Context) (*azkustoingestv2.OperationStatus, error) {
		return client.GetOperationSummary(ctx, op)
	})
}

func pollIngestionStatus(ctx context.Context, getSummary func(context.Context) (*azkustoingestv2.OperationStatus, error)) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		summary, err := getSummary(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			fmt.Printf("  Status poll error (retrying): %T\n", err)
		} else {
			fmt.Printf("  Status: succeeded=%d, failed=%d, inProgress=%d\n",
				summary.Succeeded, summary.Failed, summary.InProgress)

			if summary.Succeeded > 0 || summary.Failed > 0 {
				if summary.Failed > 0 {
					fmt.Println("  Ingestion failed; inspect operation details securely rather than logging source URLs.")
					return fmt.Errorf("queued ingestion failed for %d source(s)", summary.Failed)
				}
				fmt.Println("  Ingestion succeeded!")
				return nil
			}
		}

		timer := time.NewTimer(5 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func ingestMultipleBlobs(ctx context.Context, client *azkustoingestv2.QueuedIngestClient, database, table, blobURL1, blobURL2 string) {
	blob1, err := ingestoptions.NewBlobSource(blobURL1, ingestoptions.FormatJSON)
	if err != nil {
		log.Fatalf("Invalid first blob source (%T)", err)
	}
	blob2, err := ingestoptions.NewBlobSource(blobURL2, ingestoptions.FormatJSON)
	if err != nil {
		log.Fatalf("Invalid second blob source (%T)", err)
	}

	props := &ingestoptions.IngestRequestProperties{
		Format:              ingestoptions.FormatJSON,
		IngestionMappingRef: "Logs_mapping",
		SkipBatching:        true,
		EnableTracking:      true,
	}

	// Check how many blobs can be submitted in one request
	maxBlobs, err := client.MaxSourcesPerMultiIngest(ctx)
	if err != nil {
		log.Printf("Warning: could not get max blobs limit (%T)", err)
	} else {
		fmt.Printf("  Max blobs per request: %d\n", maxBlobs)
	}

	// Submit multiple blobs in one request
	resp, err := client.IngestBlobs(ctx,
		[]*ingestoptions.BlobSource{blob1, blob2},
		azkustoingestv2.Database(database), azkustoingestv2.Table(table),
		azkustoingestv2.RequestProperties(props))
	if err != nil {
		log.Fatalf("Multi-blob IngestBlobs failed (%T)", err)
	}

	fmt.Printf("  Multi-blob submitted! OperationID=%s\n", resp.Response.OperationID)
}

func staticTokenProvider(token string) func(ctx context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		return token, nil
	}
}

func mustEnv(key string) string {
	val := os.Getenv(key)
	if val == "" {
		log.Fatalf("Environment variable %s is required", key)
	}
	return val
}
