// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// This sample demonstrates managed streaming ingestion, which automatically
// chooses between streaming and queued ingestion based on data size and server
// response. This is the recommended client for production use.
//
// Tracking, header skipping, extent tags, and ingest-by duplicate prevention
// are effective only on the queued path, including queued fallback. These options
// do not force queued ingestion and are not applied when streaming succeeds.
// Use the queued client when those features are required for every ingestion.
//
// Usage:
//
//	export KUSTO_ENDPOINT="https://mycluster.kusto.windows.net"
//	export KUSTO_DM_ENDPOINT="https://ingest-mycluster.kusto.windows.net"
//	export KUSTO_DATABASE="mydb"
//	export KUSTO_TABLE="mytable"
//	export KUSTO_TOKEN="eyJ0eX..."
//	go run managed_streaming.go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingestv2"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

func main() {
	endpoint := mustEnv("KUSTO_ENDPOINT")
	dmEndpoint := mustEnv("KUSTO_DM_ENDPOINT")
	database := mustEnv("KUSTO_DATABASE")
	table := mustEnv("KUSTO_TABLE")
	token := mustEnv("KUSTO_TOKEN")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Create managed streaming client — needs both DM and Engine URLs
	client, err := azkustoingestv2.NewManagedStreamingClient(
		dmEndpoint, // Data Management endpoint (for queued fallback)
		endpoint,   // Engine endpoint (for streaming)
		azkustoingestv2.WithTokenProvider(staticTokenProvider(token)),
	)
	if err != nil {
		log.Fatalf("Failed to create managed streaming client (%T)", err)
	}
	defer client.Close()

	// --- Example 1: Small data → goes through streaming path ---
	fmt.Println("=== Example 1: Small data (streaming path) ===")
	ingestSmallData(ctx, client, database, table)

	// --- Example 2: Large data → automatically falls back to queued ---
	fmt.Println("\n=== Example 2: Large data (queued fallback) ===")
	ingestLargeData(ctx, client, database, table)

	// --- Example 3: JSON with mapping reference ---
	fmt.Println("\n=== Example 3: JSON with mapping reference ===")
	ingestJSON(ctx, client, database, table)

	// --- Example 4: Using the properties builder ---
	fmt.Println("\n=== Example 4: Using IngestRequestPropertiesBuilder ===")
	ingestWithBuilder(ctx, client, database, table)

	fmt.Println("\nAll managed streaming operations completed!")
}

func ingestSmallData(ctx context.Context, client *azkustoingestv2.ManagedStreamingIngestClient, database, table string) {
	// Small CSV data — will be streamed directly to engine
	csvData := "2024-01-15T10:30:00Z,abc-123,v1.0,Hello World,user1\n"

	resp, err := client.FromReader(ctx, strings.NewReader(csvData),
		azkustoingestv2.Database(database), azkustoingestv2.Table(table),
		azkustoingestv2.FileFormat(azkustoingestv2.CSV),
		azkustoingestv2.EnableTracking())
	if err != nil {
		log.Fatalf("Small data ingestion failed (%T)", err)
	}

	fmt.Printf("  Success! Used %s path, OperationID=%s\n", resp.Kind, resp.Response.OperationID)
}

func ingestLargeData(ctx context.Context, client *azkustoingestv2.ManagedStreamingIngestClient, database, table string) {
	// Disable compression so the repetitive payload exceeds the 4-MiB routing threshold.
	bigRow := fmt.Sprintf("2024-01-15T12:00:00Z,big-data,v1.0,%s,user5\n",
		strings.Repeat("X", 5*1024*1024)) // 5MB payload

	resp, err := client.FromReader(ctx, strings.NewReader(bigRow),
		azkustoingestv2.Database(database), azkustoingestv2.Table(table),
		azkustoingestv2.FileFormat(azkustoingestv2.CSV),
		azkustoingestv2.DontCompress(),
		azkustoingestv2.EnableTracking())
	if err != nil {
		// Note: This may fail if blob upload isn't configured.
		// In production, the queued path uploads to blob storage first.
		fmt.Printf("  Expected: large data triggers queued fallback. Error type: %T\n", err)
		return
	}

	fmt.Printf("  Success! Used %s path (queued fallback), OperationID=%s\n",
		resp.Kind, resp.Response.OperationID)
}

func ingestJSON(ctx context.Context, client *azkustoingestv2.ManagedStreamingIngestClient, database, table string) {
	// JSON data with a mapping reference
	jsonData := `{"header":{"time":"2024-01-15T13:00:00Z","id":"mno-345","api_version":"v3.0"},"payload":{"data":"JSON ingestion","user":"user6"}}
{"header":{"time":"2024-01-15T13:01:00Z","id":"pqr-678","api_version":"v3.0"},"payload":{"data":"More JSON","user":"user7"}}
`

	resp, err := client.FromReader(ctx, strings.NewReader(jsonData),
		azkustoingestv2.Database(database), azkustoingestv2.Table(table),
		azkustoingestv2.IngestionMappingRef("Logs_mapping", azkustoingestv2.MultiJSON),
		azkustoingestv2.EnableTracking())
	if err != nil {
		log.Fatalf("JSON ingestion failed (%T)", err)
	}

	fmt.Printf("  Success! Used %s path, OperationID=%s\n", resp.Kind, resp.Response.OperationID)
}

func ingestWithBuilder(ctx context.Context, client *azkustoingestv2.ManagedStreamingIngestClient, database, table string) {
	// The queued-only options below apply only when managed ingestion uses the queued path.
	props, err := ingestoptions.NewIngestRequestPropertiesBuilder().
		WithFormat(ingestoptions.FormatCSV).
		WithTracking(true).
		WithIgnoreFirstRecord(true). // Skip header row only on the queued path
		WithTags([]string{"ingest-by:unique-run-1"}).
		WithIfNotExists([]string{"unique-run-1"}). // Duplicate prevention only on the queued path
		WithDropByTags([]string{"v1.0"}).          // Tag queued extents for later drop-by
		Build()
	if err != nil {
		log.Fatalf("Failed to build properties (%T)", err)
	}

	csvData := "header_time,header_id,api_version,data,user\n" + // Header is not skipped on the streaming path
		"2024-01-15T14:00:00Z,stu-901,v4.0,Builder pattern,user8\n"

	resp, err := client.FromReader(ctx, strings.NewReader(csvData),
		azkustoingestv2.Database(database), azkustoingestv2.Table(table),
		azkustoingestv2.RequestProperties(props))
	if err != nil {
		log.Fatalf("Builder pattern ingestion failed (%T)", err)
	}

	fmt.Printf("  Success! Used %s path, OperationID=%s\n", resp.Kind, resp.Response.OperationID)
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
