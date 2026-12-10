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
	"time"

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

type blockedMetadataReader struct {
	io.Reader
	started chan struct{}
	release <-chan struct{}
	once    sync.Once
}

func (r *blockedMetadataReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.started) })
	<-r.release
	return r.Reader.Read(p)
}

func TestBaseClientMetadataWaitCancellation(t *testing.T) {
	for _, stage := range []string{"request", "body"} {
		for _, cancellation := range []string{"cancel", "deadline"} {
			t.Run(stage+"/"+cancellation, func(t *testing.T) {
				origin := metadataTestURL()
				defer loginEndpointCache.Delete(origin)
				started, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()
				var metadataCalls, tokenCalls, ingestCalls atomic.Int32
				metadataBody := &endpointRequestBody{Reader: strings.NewReader(
					`{"AzureAD":{"LoginEndpoint":"https://login.microsoftonline.com"}}`)}
				transport := endpointTransport(func(req *http.Request) (*http.Response, error) {
					if req.URL.Path == authMetadataPath {
						if metadataCalls.Add(1) == 1 {
							if stage == "request" {
								close(started)
								<-release
							} else {
								metadataBody.Reader = &blockedMetadataReader{
									Reader: metadataBody.Reader, started: started, release: release,
								}
							}
							return &http.Response{StatusCode: http.StatusOK, Body: metadataBody, Request: req}, nil
						}
						return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: req}, nil
					}
					ingestCalls.Add(1)
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
				})
				newClient := func() *BaseClient {
					return NewBaseClient(func(context.Context) (string, error) {
						tokenCalls.Add(1)
						return "token", nil
					}, nil, WithHTTPClient(&http.Client{Transport: transport}))
				}
				call := func(ctx context.Context, body io.Reader) <-chan error {
					client := newClient()
					done := make(chan error, 1)
					go func() {
						resp, err := client.Do(ctx, http.MethodPost, origin+"/v1/rest/ingest/db/table", body, "")
						if resp != nil {
							resp.Body.Close()
						}
						done <- err
					}()
					return done
				}
				await := func(done <-chan error) error {
					t.Helper()
					select {
					case err := <-done:
						return err
					case <-time.After(2 * time.Second):
						t.Fatal("metadata request did not finish")
						return nil
					}
				}
				ownerDone := call(t.Context(), nil)
				select {
				case <-started:
				case <-time.After(2 * time.Second):
					t.Fatal("owner did not begin its metadata lookup")
				}
				ctx, cancel := context.WithCancel(t.Context())
				wantErr := context.Canceled
				if cancellation == "deadline" {
					cancel()
					ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
					wantErr = context.DeadlineExceeded
				}
				defer cancel()
				input := &endpointRequestBody{Reader: strings.NewReader("data")}
				waiterDone := call(ctx, input)
				if cancellation == "cancel" {
					cancel()
				}
				returned := false
				select {
				case err := <-waiterDone:
					returned = true
					var serviceErr *ingestoptions.IngestServiceError
					if !errors.Is(err, wantErr) || !errors.As(err, &serviceErr) || serviceErr.FailureSubCode != "AUTH_METADATA_ERROR" {
						t.Errorf("waiter did not preserve its context error: %v", err)
					}
					if !input.closed {
						t.Error("canceled waiter's input was not closed")
					}
				case <-time.After(time.Second):
					t.Error("waiter ignored cancellation while another metadata lookup was blocked")
				}
				if metadataCalls.Load() != 1 || tokenCalls.Load() != 0 || ingestCalls.Load() != 0 {
					t.Errorf("waiter bypassed metadata validation: metadata=%d tokens=%d ingests=%d",
						metadataCalls.Load(), tokenCalls.Load(), ingestCalls.Load())
				}
				select {
				case err := <-ownerDone:
					t.Fatalf("waiter interrupted the owner's lookup: %v", err)
				default:
				}
				unblock()
				if err := await(ownerDone); err != nil {
					t.Fatalf("owner failed after release: %v", err)
				}
				if !returned {
					await(waiterDone)
					return
				}
				if err := await(call(t.Context(), nil)); err != nil {
					t.Fatalf("later client failed to reuse cached metadata: %v", err)
				}
				if !metadataBody.closed || metadataCalls.Load() != 1 || tokenCalls.Load() != 2 || ingestCalls.Load() != 2 {
					t.Errorf("successful metadata was not closed and shared: closed=%t metadata=%d tokens=%d ingests=%d",
						metadataBody.closed, metadataCalls.Load(), tokenCalls.Load(), ingestCalls.Load())
				}
			})
		}
	}
}

func TestGetLoginEndpointAlreadyCanceled(t *testing.T) {
	for _, cached := range []bool{false, true} {
		t.Run(fmt.Sprintf("cached=%t", cached), func(t *testing.T) {
			origin := metadataTestURL()
			defer loginEndpointCache.Delete(origin)
			var calls int
			client := &http.Client{Transport: endpointTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: req}, nil
			})}
			if cached {
				if _, err := getLoginEndpoint(t.Context(), origin, client); err != nil {
					t.Fatal(err)
				}
			}
			before := calls
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			for range 32 {
				if _, err := getLoginEndpoint(ctx, origin, client); !errors.Is(err, context.Canceled) {
					t.Fatalf("already-canceled lookup must return cancellation: %v", err)
				}
			}
			if calls != before {
				t.Fatal("already-canceled lookup issued an HTTP request")
			}
		})
	}
}

func TestGetLoginEndpointCanceledOwnerRetriesForWaiters(t *testing.T) {
	origin := metadataTestURL()
	defer loginEndpointCache.Delete(origin)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	var calls atomic.Int32
	client := &http.Client{Transport: endpointTransport(func(req *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		return &http.Response{StatusCode: http.StatusOK, Request: req,
			Body: io.NopCloser(strings.NewReader(`{"AzureAD":{"LoginEndpoint":"https://login.microsoftonline.com"}}`))}, nil
	})}
	ownerDone := make(chan error, 1)
	go func() {
		_, err := getLoginEndpoint(ctx, origin, client)
		ownerDone <- err
	}()
	<-started
	waitCtx, stopWaiting := context.WithTimeout(t.Context(), 2*time.Second)
	defer stopWaiting()
	var waiters sync.WaitGroup
	for range 16 {
		waiters.Go(func() {
			endpoint, err := getLoginEndpoint(waitCtx, origin, client)
			if err != nil || endpoint != "https://login.microsoftonline.com" {
				t.Errorf("waiter inherited the owner's cancellation or failed to retry: endpoint=%q err=%v", endpoint, err)
			}
		})
	}
	cancel()
	if err := <-ownerDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("owner cancellation was not preserved: %v", err)
	}
	waiters.Wait()
	if calls.Load() != 2 {
		t.Fatalf("expected one canceled fetch and one shared retry, got %d fetches", calls.Load())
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
