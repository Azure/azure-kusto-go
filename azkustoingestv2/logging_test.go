// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/policy"
)

func TestIngestionLogsDoNotExposeBlobCredentials(t *testing.T) {
	for _, credential := range []string{"?sv=2026&sig=SAS_SECRET", ";KEY_SECRET"} {
		for _, mode := range []string{"streaming", "managed", "queued-retry"} {
			t.Run(mode+credential, func(t *testing.T) {
				blobURL := "https://account.blob.core.windows.net/container/data.csv" + credential
				var logs bytes.Buffer
				logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
				streams, submits := 0, 0
				transport := endpointCorrectionTransport(func(req *http.Request) (*http.Response, error) {
					status, body := http.StatusOK, ""
					switch req.URL.Path {
					case "/v1/rest/ingestion/configuration":
						body = `{"ingestionSettings":{"maxBlobsPerBatch":70}}`
					case "/v1/rest/ingest/db/table":
						streams++
						var payload struct{ SourceURI string }
						if err := json.NewDecoder(req.Body).Decode(&payload); err != nil {
							t.Fatal(err)
						}
						if payload.SourceURI != blobURL {
							t.Error("streaming request changed the credential-bearing blob URI")
						}
						if mode == "managed" {
							status = http.StatusServiceUnavailable
						}
					case "/v1/rest/ingestion/queued/db/table":
						submits++
						var payload ingestRequest
						if err := json.NewDecoder(req.Body).Decode(&payload); err != nil {
							t.Fatal(err)
						}
						if len(payload.Blobs) != 1 || payload.Blobs[0].URL != blobURL {
							t.Error("queued request changed the credential-bearing blob URI")
						}
						if mode == "queued-retry" && submits == 1 {
							status = http.StatusServiceUnavailable
						} else {
							body = `{"ingestionOperationId":"operation"}`
						}
					default:
						t.Fatalf("unexpected request: %s", req.URL.Path)
					}
					if status != http.StatusOK {
						payload, err := json.Marshal(map[string]any{"error": map[string]any{
							"code": "Unavailable", "message": blobURL + " bare SAS_SECRET KEY_SECRET", "@permanent": false,
						}})
						if err != nil {
							t.Fatal(err)
						}
						body = string(payload)
					}
					return &http.Response{StatusCode: status, Header: make(http.Header),
						Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
				})
				opts := []ClientOption{WithHTTPClient(&http.Client{Transport: transport}),
					WithTokenProvider(func(context.Context) (string, error) { return "token", nil })}
				var client sourceIngestClient
				switch mode {
				case "streaming":
					c, err := NewStreamingClient("https://cluster.kusto.windows.net", opts...)
					if err != nil {
						t.Fatal(err)
					}
					c.logger = logger
					client = c
				case "managed":
					opts = append(opts, withManagedStreamingPolicy(policy.NewDefaultManagedStreamingPolicy(
						policy.WithPolicyRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 1)))))
					c, err := NewManagedStreamingClient("https://ingest-cluster.kusto.windows.net",
						"https://cluster.kusto.windows.net", opts...)
					if err != nil {
						t.Fatal(err)
					}
					c.logger, c.streamingClient.logger, c.queuedClient.logger = logger, logger, logger
					client = c
				case "queued-retry":
					opts = append(opts, WithQueuedSubmitRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 1)))
					c, err := NewQueuedClient("https://ingest-cluster.kusto.windows.net", opts...)
					if err != nil {
						t.Fatal(err)
					}
					c.logger = logger
					client = c
				}
				t.Cleanup(func() { _ = client.Close() })
				source, err := ingestoptions.NewBlobSource(blobURL, ingestoptions.FormatCSV)
				if err != nil {
					t.Fatal(err)
				}
				source.BlobExactSize = 1
				if _, err := client.ingestSource(t.Context(), "db", "table", source, nil); err != nil {
					t.Fatal(err)
				}
				for _, secret := range []string{"SAS_SECRET", "KEY_SECRET", blobURL} {
					if strings.Contains(logs.String(), secret) {
						t.Fatalf("SDK logs exposed blob credentials: %s", logs.String())
					}
				}
				switch mode {
				case "streaming":
					if streams != 1 || !strings.Contains(logs.String(), source.SourceID().String()) {
						t.Fatal("streaming diagnostics must retain the source ID")
					}
				case "managed":
					if submits != 1 || !strings.Contains(logs.String(), "falling back to queued") {
						t.Fatal("expected managed fallback to remain observable")
					}
				case "queued-retry":
					if submits != 2 || !strings.Contains(logs.String(), "retrying queued ingestion") {
						t.Fatal("expected queued retry to remain observable")
					}
				}
			})
		}
	}
}

func TestQueuedDuplicateAndConfigurationLogsOmitCredentials(t *testing.T) {
	const blobURL = "https://account.blob.core.windows.net/container/data.csv;KEY_SECRET"
	var logs bytes.Buffer
	client, err := NewQueuedClient("https://ingest-cluster.kusto.windows.net",
		WithHTTPClient(&http.Client{Transport: endpointCorrectionTransport(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path != "/v1/rest/ingestion/configuration" {
				t.Fatalf("duplicate sources must not be submitted: %s", req.URL.Path)
			}
			return nil, errors.New(blobURL + "?sig=SAS_SECRET")
		})}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.logger = slog.New(slog.NewTextHandler(&logs, nil))
	source, err := ingestoptions.NewBlobSource(blobURL, ingestoptions.FormatCSV)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.ingestBlobs(t.Context(), "db", "table", []*ingestoptions.BlobSource{source, source}, nil)
	if err == nil || !strings.Contains(err.Error(), "duplicate blob source") {
		t.Fatalf("duplicate detection changed: %v", err)
	}
	if !strings.Contains(logs.String(), "failed to get max sources") {
		t.Fatal("configuration failure was not logged")
	}
	for _, secret := range []string{"SAS_SECRET", "KEY_SECRET", blobURL} {
		if strings.Contains(logs.String(), secret) || strings.Contains(err.Error(), secret) {
			t.Fatal("configuration log or duplicate error exposed blob credentials")
		}
	}
}

func TestSourceCleanupLogsOmitCredentials(t *testing.T) {
	var logs bytes.Buffer
	failure := errors.New("https://storage.example/file.csv?sig=SAS_SECRET;KEY_SECRET")
	reader := &trackedTestStream{Reader: strings.NewReader("data"), closeErr: failure}
	source := ingestoptions.NewStreamSource(reader, ingestoptions.FormatCSV, ingestoptions.WithLeaveOpen(false))
	closeIngestionSource(source, slog.New(slog.NewTextHandler(&logs, nil)))
	if reader.closes.Load() != 1 || !strings.Contains(logs.String(), "failed to close ingestion source") {
		t.Fatal("source cleanup failure was not handled and logged")
	}
	for _, secret := range []string{"SAS_SECRET", "KEY_SECRET"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("cleanup log exposed credentials: %s", logs.String())
		}
	}
	if !strings.Contains(logs.String(), fmt.Sprintf("%T", failure)) {
		t.Fatal("cleanup log lost error classification")
	}
}
