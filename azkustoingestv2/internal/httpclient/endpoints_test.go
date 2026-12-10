// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package httpclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

var metadataTestSequence atomic.Uint64

func metadataTestURL() string {
	return fmt.Sprintf("https://auth-metadata-test-%d.kusto.windows.net", metadataTestSequence.Add(1))
}

func TestBaseClientMetadataFailures(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		permanent bool
	}{
		{"unavailable", http.StatusServiceUnavailable, "", false},
		{"invalid-json", http.StatusOK, "{", false},
		{"nonempty-not-found", http.StatusNotFound, "not json", false},
		{"missing-cloud", http.StatusOK, "{}", true},
		{"wrong-cloud", http.StatusOK, `{"AzureAD":{"LoginEndpoint":"https://login.microsoftonline.us"}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metadataCalls, tokenCalls, ingestCalls := 0, 0, 0
			metadataBody := &endpointRequestBody{Reader: strings.NewReader(tc.body)}
			client := NewBaseClient(func(context.Context) (string, error) {
				tokenCalls++
				return "token", nil
			}, nil, WithHTTPClient(&http.Client{Transport: endpointTransport(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == authMetadataPath {
					metadataCalls++
					assertHeader(t, req.Header, "Authorization", "")
					if metadataCalls == 1 {
						return &http.Response{StatusCode: tc.status, Status: http.StatusText(tc.status),
							Body: metadataBody, Request: req}, nil
					}
					return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: req}, nil
				}
				ingestCalls++
				assertHeader(t, req.Header, "Authorization", "Bearer token")
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
			})}))
			url := metadataTestURL() + "/v1/rest/ingest/db/table"
			body := &endpointRequestBody{Reader: strings.NewReader("data")}
			_, err := client.Do(t.Context(), http.MethodPost, url, body, "")
			if err == nil || !body.closed || !metadataBody.closed || tokenCalls != 0 || ingestCalls != 0 {
				t.Fatalf("validation must fail before ingestion and close both bodies: err=%v inputClosed=%v metadataClosed=%v tokens=%d ingests=%d",
					err, body.closed, metadataBody.closed, tokenCalls, ingestCalls)
			}
			if tc.permanent {
				var clientErr *ingestoptions.IngestClientError
				if !errors.As(err, &clientErr) || !clientErr.IsPermanent {
					t.Fatalf("expected permanent trust error, got %v", err)
				}
			} else {
				var serviceErr *ingestoptions.IngestServiceError
				if !errors.As(err, &serviceErr) || serviceErr.IsPermanent {
					t.Fatalf("expected retryable metadata error, got %v", err)
				}
			}
			response, err := client.Do(t.Context(), http.MethodPost, url, nil, "")
			if response != nil {
				response.Body.Close()
			}
			if tc.permanent {
				if err == nil || metadataCalls != 1 || tokenCalls != 0 || ingestCalls != 0 {
					t.Fatalf("trust rejection should reuse metadata without authenticating: err=%v metadata=%d tokens=%d ingests=%d",
						err, metadataCalls, tokenCalls, ingestCalls)
				}
			} else if err != nil || metadataCalls != 2 || tokenCalls != 1 || ingestCalls != 1 {
				t.Fatalf("transient metadata failure should be retried: err=%v metadata=%d tokens=%d ingests=%d",
					err, metadataCalls, tokenCalls, ingestCalls)
			}
		})
	}
}

func TestBaseClientMetadataCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := NewBaseClient(func(context.Context) (string, error) {
		t.Error("canceled metadata request must not acquire a token")
		return "", nil
	}, nil, WithHTTPClient(&http.Client{Transport: endpointTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != authMetadataPath {
			t.Errorf("unexpected authenticated request: %s", req.URL)
		}
		cancel()
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}))
	body := &endpointRequestBody{Reader: strings.NewReader("data")}
	_, err := client.Do(ctx, http.MethodPost, metadataTestURL(), body, "")
	if !errors.Is(err, context.Canceled) || !body.closed {
		t.Fatalf("metadata must honor caller cancellation and close input: err=%v closed=%v", err, body.closed)
	}
}

func TestBaseClientCachesMetadataAcrossConcurrentClients(t *testing.T) {
	var metadataCalls, ingestCalls atomic.Int32
	transport := endpointTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == authMetadataPath {
			metadataCalls.Add(1)
			assertHeader(t, req.Header, "Authorization", "")
			return &http.Response{StatusCode: http.StatusOK,
				Body:    io.NopCloser(strings.NewReader(`{"AzureAD":{"LoginEndpoint":"https://login.microsoftonline.com"}}`)),
				Request: req}, nil
		}
		ingestCalls.Add(1)
		assertHeader(t, req.Header, "Authorization", "Bearer token")
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
	})
	url := metadataTestURL()
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client := NewBaseClient(func(context.Context) (string, error) { return "token", nil },
				nil, WithHTTPClient(&http.Client{Transport: transport}))
			for _, path := range []string{"/v1/rest/ingestion/configuration", "/v1/rest/ingest/db/table"} {
				response, err := client.Do(t.Context(), http.MethodPost, url+path, nil, "")
				if err != nil {
					t.Errorf("request failed: %v", err)
					return
				}
				response.Body.Close()
			}
		}()
	}
	wg.Wait()
	if metadataCalls.Load() != 1 || ingestCalls.Load() != 24 {
		t.Fatalf("expected one metadata lookup and all requests: metadata=%d requests=%d",
			metadataCalls.Load(), ingestCalls.Load())
	}
}

func TestBaseClientEmptyMetadataAndUnauthenticatedHTTP(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			url := strings.Replace(metadataTestURL(), "https://", "http://", 1)
			var metadataCalled, ingestCalled bool
			client := NewBaseClient(nil, nil, WithHTTPClient(&http.Client{Transport: endpointTransport(func(req *http.Request) (*http.Response, error) {
				assertHeader(t, req.Header, "Authorization", "")
				if req.URL.Path == authMetadataPath {
					metadataCalled = true
					return &http.Response{StatusCode: status, Body: http.NoBody, Request: req}, nil
				}
				ingestCalled = true
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
			})}))
			response, err := client.Do(t.Context(), http.MethodPost, url+"/v1/rest/ingest/db/table", nil, "")
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			if !metadataCalled || !ingestCalled {
				t.Fatalf("expected metadata discovery and unauthenticated HTTP ingestion: metadata=%v ingestion=%v",
					metadataCalled, ingestCalled)
			}
		})
	}
}
