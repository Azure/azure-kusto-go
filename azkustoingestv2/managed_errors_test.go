// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/policy"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/testutil"
)

func withManagedStreamingPolicy(p policy.ManagedStreamingPolicy) ClientOption {
	return func(c *clientConfig) { c.ManagedStreamingPolicy = p }
}

type managedErrorPolicy struct {
	policy.ManagedStreamingPolicy
	failures []policy.ManagedStreamingRequestFailureDetails
}

func (p *managedErrorPolicy) StreamingErrorCallback(source ingestoptions.IngestionSource, database, table string, details policy.ManagedStreamingRequestFailureDetails) {
	p.failures = append(p.failures, details)
	p.ManagedStreamingPolicy.StreamingErrorCallback(source, database, table, details)
}

func TestManagedStreamingRetriesHTTPTransientErrors(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		category policy.ManagedStreamingErrorCategory
	}{
		{"throttle-without-metadata", 429, `{"error":{"code":"TooManyRequests","message":"maximum allowed request rate exceeded"}}`, policy.ErrorCategoryThrottled},
		{"throttle-with-service-code", 429, `{"error":{"code":"Busy","message":"Try later","@failureCode":"12345"}}`, policy.ErrorCategoryThrottled},
		{"throttle-without-json", 429, "Too many requests", policy.ErrorCategoryThrottled},
		{"server-error-without-json", 500, "Internal Server Error", policy.ErrorCategoryOther},
		{"unavailable-with-conflicting-service-code", 503, `{"error":{"code":"Unavailable","message":"Try later","@failureCode":"429"}}`, policy.ErrorCategoryOther},
		{"numeric-unavailable-with-conflicting-service-code", 503, `{"error":{"code":"Unavailable","message":"Try later","@failureCode":429}}`, policy.ErrorCategoryOther},
		{"numeric-transient-client-error", 400, `{"error":{"code":"Retry","message":"Try later","@failureCode":12345,"@permanent":false}}`, policy.ErrorCategoryOther},
		{"request-timeout", 408, "Request timed out", policy.ErrorCategoryOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/v1/rest/ingest/db/table" {
					t.Errorf("temporary streaming error unexpectedly used another endpoint: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Error(err)
				}
				if attempts.Add(1) == 1 {
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.body)
					return
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()
			p := &managedErrorPolicy{ManagedStreamingPolicy: policy.NewDefaultManagedStreamingPolicy(
				policy.WithPolicyRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 2)),
			)}
			client, err := NewManagedStreamingClient(server.URL, withManagedStreamingPolicy(p))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			t.Cleanup(client.queuedClient.configCache.Close)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			source := ingestoptions.NewStreamSource(io.NopCloser(strings.NewReader("a,b\n1,2\n")), ingestoptions.FormatCSV)
			t.Cleanup(func() { _ = source.Close() })
			response, err := client.ingestSource(ctx, "db", "table", source, nil)
			if err != nil {
				t.Fatal(err)
			}
			if attempts.Load() != 2 || response.Kind != ingestoptions.IngestKindStreaming {
				t.Fatalf("expected streaming retry then success, got %d attempts and %+v", attempts.Load(), response)
			}
			if len(p.failures) != 1 || p.failures[0].IsPermanent || p.failures[0].ErrorCategory != tc.category {
				t.Fatalf("incorrect failure policy details: %+v", p.failures)
			}
		})
	}
}

func TestManagedStreamingReturnsPermanentErrorsWithoutFallback(t *testing.T) {
	for _, tc := range []struct {
		name           string
		status         int
		body           string
		firstTransient bool
		failureCode    int
	}{
		{"forbidden", http.StatusForbidden, "Forbidden", false, 0},
		{"schema", http.StatusBadRequest, `{"error":{"code":"BadRequest","message":"incompatible schema","@permanent":true}}`, false, 0},
		{"streaming-disabled", http.StatusBadRequest, `{"error":{"code":"BadRequest","message":"streaming ingestion is disabled","@permanent":true}}`, false, 0},
		{"payload-too-large", http.StatusRequestEntityTooLarge, "Payload too large", false, 0},
		{"explicit-permanent-service-error", http.StatusServiceUnavailable, `{"error":{"code":"Rejected","@permanent":true}}`, false, 0},
		{"explicit-permanent-throttle", http.StatusTooManyRequests, `{"error":{"code":"Rejected","@permanent":true}}`, false, 0},
		{"transient-then-permanent", http.StatusBadRequest, `{"error":{"code":"BadRequest","message":"incompatible schema","@permanent":true}}`, true, 0},
		{"numeric-permanent-service-error", http.StatusServiceUnavailable, `{"error":{"code":"Rejected","@failureCode":12345,"@permanent":true}}`, false, 12345},
		{"quoted-permanent-service-error", http.StatusServiceUnavailable, `{"error":{"code":"Rejected","@failureCode":"12345","@permanent":true}}`, false, 12345},
		{"numeric-permanent-throttle", http.StatusTooManyRequests, `{"error":{"code":"Rejected","@failureCode":12345,"@permanent":true}}`, false, 12345},
		{"transient-then-numeric-permanent", http.StatusServiceUnavailable, `{"error":{"code":"Rejected","@failureCode":12345,"@permanent":true}}`, true, 12345},
	} {
		for _, blob := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/blob=%v", tc.name, blob), func(t *testing.T) {
				var attempts, dmRequests atomic.Int32
				server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/v1/rest/ingest/db/table" {
						dmRequests.Add(1)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Error(err)
					}
					if attempts.Add(1) == 1 && tc.firstTransient {
						w.WriteHeader(http.StatusTooManyRequests)
						_, _ = io.WriteString(w, "Try later")
						return
					}
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.body)
				}))
				defer server.Close()
				p := &managedErrorPolicy{ManagedStreamingPolicy: policy.NewDefaultManagedStreamingPolicy(
					policy.WithPolicyRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 3)),
				)}
				client, err := NewManagedStreamingClient(server.URL, withManagedStreamingPolicy(p))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = client.Close() })
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				for range 2 {
					var source ingestoptions.IngestionSource
					if blob {
						source, err = ingestoptions.NewBlobSource("https://storage/data.csv", ingestoptions.FormatCSV)
						if err != nil {
							t.Fatal(err)
						}
					} else {
						local := ingestoptions.NewStreamSource(io.NopCloser(strings.NewReader("a,b\n1,2\n")), ingestoptions.FormatCSV)
						t.Cleanup(func() { _ = local.Close() })
						source = local
					}
					response, err := client.ingestSource(ctx, "db", "table", source, nil)
					if response != nil || err == nil || !isPermError(err) || extractStatusCode(err) != tc.status {
						t.Fatalf("expected original permanent HTTP %d error, got response=%v err=%v", tc.status, response, err)
					}
					if tc.failureCode != 0 {
						var rejected *ingestoptions.IngestRequestError
						if !errors.As(err, &rejected) || rejected.FailureCode != tc.failureCode {
							t.Fatalf("permanent streaming error lost service code %d: %v", tc.failureCode, err)
						}
					}
					if len(p.failures) == 0 || err != p.failures[len(p.failures)-1].Err {
						t.Fatalf("original streaming error was not returned: %v", err)
					}
					if p.ShouldDefaultToQueuedIngestion(source, "db", "table") {
						t.Fatal("permanent failure caused subsequent requests to bypass streaming")
					}
				}
				wantAttempts := int32(2)
				if tc.firstTransient {
					wantAttempts++
				}
				if attempts.Load() != wantAttempts || dmRequests.Load() != 0 || len(p.failures) != int(wantAttempts) {
					t.Fatalf("expected %d streaming attempts and no DM calls; got streaming=%d DM=%d callbacks=%d",
						wantAttempts, attempts.Load(), dmRequests.Load(), len(p.failures))
				}
			})
		}
	}
}

func TestManagedStreamingAttemptsStreamingAfterQueuedFallback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		message string
	}{
		{"throttled", http.StatusTooManyRequests, "Too many requests"},
		{"table-configuration", http.StatusServiceUnavailable, "incompatible update policy"},
		{"streaming-off", http.StatusServiceUnavailable, "streaming ingestion is disabled"},
		{"explicit-transient-client-error", http.StatusBadRequest, "Try later"},
	} {
		for _, blob := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/blob=%t", tc.name, blob), func(t *testing.T) {
				var attempts, submissions atomic.Int32
				var server *httptest.Server
				server = testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Error(err)
					}
					w.Header().Set("Content-Type", "application/json")
					switch r.URL.Path {
					case "/v1/rest/ingest/db/table":
						if attempts.Add(1) <= 2 {
							w.WriteHeader(tc.status)
							_, _ = fmt.Fprintf(w, `{"error":{"code":"Transient","message":%q,"@failureCode":12345,"@permanent":false}}`, tc.message)
							return
						}
						_, _ = io.WriteString(w, `{}`)
					case "/v1/rest/ingestion/configuration":
						_, _ = fmt.Fprintf(w, `{"containerSettings":{"lakeFolders":[{"path":%q}]},"ingestionSettings":{"maxBlobsPerBatch":70}}`,
							server.URL+"/workspace/lakehouse/Files/Ingestions")
					case "/v1/rest/ingestion/queued/db/table":
						submissions.Add(1)
						_, _ = io.WriteString(w, `{"ingestionOperationId":"fallback-operation"}`)
					default:
						if !strings.HasPrefix(r.URL.Path, "/workspace/") {
							t.Errorf("unexpected request: %s %s", r.Method, r.URL)
							w.WriteHeader(http.StatusBadRequest)
							return
						}
						w.Header().Set("ETag", `"uploaded"`)
						w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
						switch r.URL.Query().Get("action") {
						case "append":
							w.WriteHeader(http.StatusAccepted)
						case "flush":
							w.WriteHeader(http.StatusOK)
						default:
							w.WriteHeader(http.StatusCreated)
						}
					}
				}))
				defer server.Close()
				p := policy.NewDefaultManagedStreamingPolicy(
					policy.WithPolicyRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 2)))
				client, err := NewManagedStreamingClient(server.URL, withManagedStreamingPolicy(p))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = client.Close() })
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				for _, kind := range []ingestoptions.IngestKind{ingestoptions.IngestKindQueued, ingestoptions.IngestKindStreaming} {
					var source ingestoptions.IngestionSource
					if blob {
						source, err = ingestoptions.NewBlobSource("https://storage.example/data.csv", ingestoptions.FormatCSV)
						if err != nil {
							t.Fatal(err)
						}
					} else {
						source = ingestoptions.NewStreamSource(io.NopCloser(strings.NewReader("a,b\n1,2\n")),
							ingestoptions.FormatCSV, ingestoptions.WithLeaveOpen(false))
					}
					result, err := client.ingestSource(ctx, "db", "table", source, nil)
					if err != nil || result == nil || result.Kind != kind {
						t.Fatalf("expected ingestion kind %v, got result=%v err=%v", kind, result, err)
					}
				}
				if attempts.Load() != 3 || submissions.Load() != 1 {
					t.Fatalf("expected streaming retries, one queued fallback, then a fresh streaming attempt; streaming=%d queued=%d",
						attempts.Load(), submissions.Load())
				}
			})
		}
	}
}

func TestCategorizeErrorPrefersHTTPStatus(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		category policy.ManagedStreamingErrorCategory
	}{
		{
			"http-throttle-over-service-code-and-message",
			&ingestoptions.IngestServiceError{IngestError: ingestoptions.IngestError{
				HTTPStatusCode: 429, FailureCode: 413, Message: "maximum allowed requests exceeded",
			}},
			policy.ErrorCategoryThrottled,
		},
		{
			"http-size-over-service-code",
			&ingestoptions.IngestRequestError{IngestError: ingestoptions.IngestError{
				HTTPStatusCode: 413, FailureCode: 429, Message: "Request rejected",
			}},
			policy.ErrorCategoryRequestPropertiesPreventStreaming,
		},
		{
			"legacy-caller-failure-code",
			ingestoptions.NewIngestServiceError("Try later", nil, 429, ""),
			policy.ErrorCategoryThrottled,
		},
		{
			"wrapped-http-status",
			fmt.Errorf("request failed: %w", ingestoptions.NewIngestClientError("wrapper",
				&ingestoptions.IngestError{HTTPStatusCode: 429}, false)),
			policy.ErrorCategoryThrottled,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := categorizeError(tc.err); got != tc.category {
				t.Fatalf("category = %v, want %v", got, tc.category)
			}
		})
	}
}
