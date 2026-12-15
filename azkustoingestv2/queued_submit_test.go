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
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/httpclient"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/policy"
)

func queuedSubmitTestClient(transport http.RoundTripper) *QueuedIngestClient {
	base := httpclient.NewBaseClient(nil, nil, httpclient.WithHTTPClient(&http.Client{Transport: transport}))
	client := newQueuedIngestClient(NewAPIClient("https://ingest-cluster.kusto.windows.net", "", base), nil, nil, false)
	client.submitRetryPolicy = ingestoptions.NewSimpleRetryPolicy(0, 2)
	return client
}

func TestQueuedSubmitRetryClassification(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		retry     bool
		permanent bool
	}{
		{"transient-service", 503, `{"error":{"code":"Busy","@permanent":false}}`, true, false},
		{"numeric-transient-service", 503, `{"error":{"code":"Busy","@failureCode":12345,"@permanent":false}}`, true, false},
		{"quoted-transient-service", 503, `{"error":{"code":"Busy","@failureCode":"12345","@permanent":false}}`, true, false},
		{"explicit-transient-400", 400, `{"error":{"code":"Busy","@permanent":false}}`, true, false},
		{"throttled-text", 429, "Too many requests", true, false},
		{"throttled-explicit-permanent", 429, `{"error":{"@permanent":true}}`, true, true},
		{"unavailable-no-flag", 503, `{"error":{"code":"Busy"}}`, false, false},
		{"gateway-text", 502, "Bad gateway", false, false},
		{"explicit-permanent", 503, `{"error":{"@permanent":true}}`, false, true},
		{"numeric-explicit-permanent", 503, `{"error":{"@failureCode":12345,"@permanent":true}}`, false, true},
		{"quoted-explicit-permanent", 503, `{"error":{"@failureCode":"12345","@permanent":true}}`, false, true},
		{"bad-request", 400, `{"error":{"message":"Bad request"}}`, false, true},
		{"unauthorized", 401, "Unauthorized", false, true},
		{"request-timeout", 408, "Request timed out", false, false},
		{"not-found-explicit-transient", 404, `{"error":{"@permanent":false}}`, false, false},
		{"numeric-not-found-explicit-transient", 404, `{"error":{"@failureCode":12345,"@permanent":false}}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var bodies [][]byte
			var responses []*cleanupResponseBody
			client := queuedSubmitTestClient(endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Fatal(err)
				}
				r.Body.Close()
				bodies = append(bodies, body)
				status, text := tc.status, tc.body
				if len(bodies) > 1 {
					status, text = 200, `{"ingestionOperationId":"accepted"}`
				}
				responseBody := &cleanupResponseBody{Reader: strings.NewReader(text)}
				responses = append(responses, responseBody)
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: responseBody, Request: r}, nil
			}))
			request := &ingestRequest{
				Timestamp:  "2026-12-08T20:00:00Z",
				Blobs:      []ingestBlob{{URL: "https://storage.blob.core.windows.net/c/data.csv?sig=test", SourceID: "source-id"}},
				Properties: ingestRequestPayload{EnableTracking: true},
			}
			response, err := client.submitWithRetries(context.Background(), "db", "table", request)
			if tc.retry {
				if err != nil || response == nil || response.OperationID != "accepted" || len(bodies) != 2 {
					t.Fatalf("expected retry and acceptance: attempts=%d response=%+v error=%v", len(bodies), response, err)
				}
				if !bytes.Equal(bodies[0], bodies[1]) {
					t.Fatal("retry changed the request body")
				}
			} else {
				var failure *queuedSubmitError
				if err == nil || len(bodies) != 1 || !errors.As(err, &failure) {
					t.Fatalf("unsafe failure was not returned immediately: attempts=%d error=%v", len(bodies), err)
				}
				var base *ingestoptions.IngestError
				var service *ingestoptions.IngestServiceError
				var rejected *ingestoptions.IngestRequestError
				switch {
				case errors.As(err, &base):
				case errors.As(err, &service):
					base = &service.IngestError
				case errors.As(err, &rejected):
					base = &rejected.IngestError
				default:
					t.Fatalf("missing typed ingestion error: %v", err)
				}
				if base.HTTPStatusCode != tc.status || base.IsPermanent != tc.permanent {
					t.Fatalf("incorrect error classification: %+v", base)
				}
			}
			for _, body := range responses {
				if body.closes.Load() != 1 {
					t.Fatalf("response closed %d times", body.closes.Load())
				}
			}
		})
	}
}

func TestQueuedSubmitTransportAndUnknownOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
		body   io.Reader
		retry  bool
	}{
		{name: "dial-refused", err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, retry: true},
		{name: "dns", err: &net.DNSError{Err: "no such host", Name: "cluster"}, retry: true},
		{name: "connect-timeout", err: &net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded}, retry: true},
		{name: "response-lost", err: io.EOF},
		{name: "read-timeout", err: &net.OpError{Op: "read", Net: "tcp", Err: context.DeadlineExceeded}},
		{name: "connection-reset", err: &net.OpError{Op: "write", Net: "tcp", Err: errors.New("connection reset")}},
		{name: "malformed-success", status: 200, body: strings.NewReader("{")},
		{name: "lost-success-body", status: 200, body: iotest.ErrReader(io.ErrUnexpectedEOF)},
		{name: "missing-operation-id", status: 200, body: strings.NewReader("{}")},
		{name: "empty-success", status: 200, body: strings.NewReader("")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempts := 0
			client := queuedSubmitTestClient(endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
				r.Body.Close()
				attempts++
				if attempts == 1 {
					if tc.err != nil {
						return nil, tc.err
					}
					return &http.Response{StatusCode: tc.status, Header: make(http.Header), Body: io.NopCloser(tc.body), Request: r}, nil
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header),
					Body: io.NopCloser(strings.NewReader(`{"ingestionOperationId":"accepted"}`)), Request: r}, nil
			}))
			response, err := client.submitWithRetries(context.Background(), "db", "table", &ingestRequest{})
			if tc.retry {
				if err != nil || response == nil || attempts != 2 {
					t.Fatalf("connection failure was not retried: attempts=%d error=%v", attempts, err)
				}
			} else if err == nil || attempts != 1 || !strings.Contains(err.Error(), "OperationId unknown") {
				t.Fatalf("ambiguous request was retried or not identified: attempts=%d error=%v", attempts, err)
			}
			if !tc.retry && tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("transport cause lost: %v", err)
			}
		})
	}
}

func TestQueuedSubmitAuthenticationFailureIsNotAnUnknownSubmission(t *testing.T) {
	want := &net.DNSError{Err: "token endpoint unavailable", Name: "identity"}
	calls := 0
	base := httpclient.NewBaseClient(func(context.Context) (string, error) { return "", want }, nil,
		httpclient.WithHTTPClient(&http.Client{Transport: endpointCorrectionTransport(func(*http.Request) (*http.Response, error) {
			calls++
			t.Error("authentication failure sent an HTTP request")
			return nil, io.EOF
		})}))
	client := newQueuedIngestClient(NewAPIClient("https://ingest-cluster.kusto.windows.net", "", base), nil, nil, false)
	_, err := client.submitWithRetries(context.Background(), "db", "table", &ingestRequest{})
	if !errors.Is(err, want) || calls != 0 || strings.Contains(err.Error(), "outcome is unknown") {
		t.Fatalf("authentication failure misclassified: calls=%d error=%v", calls, err)
	}
}

func TestQueuedSubmitAcceptedResponseIsNotResubmitted(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("response-lost=%t", lost), func(t *testing.T) {
			var accepted atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				accepted.Add(1)
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Error(err)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"ingestionOperationId":"accepted"}`)
			}))
			defer server.Close()
			base := http.DefaultTransport.(*http.Transport).Clone()
			defer base.CloseIdleConnections()
			client := queuedSubmitTestClient(endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
				response, err := base.RoundTrip(r)
				if err != nil {
					return response, err
				}
				_, readErr := io.Copy(io.Discard, response.Body)
				closeErr := response.Body.Close()
				if err := errors.Join(readErr, closeErr); err != nil {
					return nil, err
				}
				if lost {
					return nil, io.ErrUnexpectedEOF
				}
				response.Body = io.NopCloser(strings.NewReader("{"))
				return response, nil
			}))
			client.apiClient.DMURL = server.URL
			_, err := client.submitWithRetries(context.Background(), "db", "table", &ingestRequest{})
			if err == nil || accepted.Load() != 1 || !strings.Contains(err.Error(), "OperationId unknown") {
				t.Fatalf("accepted request was resubmitted or not reported as unknown: accepted=%d error=%v", accepted.Load(), err)
			}
		})
	}
}

func TestQueuedSubmitPolicyAndCancellation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		policy     ingestoptions.IngestRetryPolicy
		retryAfter string
		cancel     bool
		wantCalls  int
	}{
		{"disabled", ingestoptions.NewSimpleRetryPolicy(0, 0), "", false, 1},
		{"two-retries", ingestoptions.NewCustomRetryPolicy([]time.Duration{0, 0}), "", false, 3},
		{"excessive-retry-after", ingestoptions.NewSimpleRetryPolicy(0, 2), "61", false, 1},
		{"overflow-retry-after", ingestoptions.NewSimpleRetryPolicy(0, 2), "999999999999999999999999", false, 1},
		{"cancel-retry-after-wait", ingestoptions.NewSimpleRetryPolicy(0, 2), "60", true, 1},
		{"cancel-policy-wait", ingestoptions.NewSimpleRetryPolicy(time.Hour, 2), "", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := queuedSubmitTestClient(endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
				r.Body.Close()
				calls++
				header := make(http.Header)
				header.Set("Retry-After", tc.retryAfter)
				return &http.Response{StatusCode: 503, Header: header,
					Body: io.NopCloser(strings.NewReader(`{"error":{"@permanent":false}}`)), Request: r}, nil
			}))
			client.submitRetryPolicy = tc.policy
			ctx := context.Background()
			if tc.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 25*time.Millisecond)
				defer cancel()
			}
			_, err := client.submitWithRetries(ctx, "db", "table", &ingestRequest{})
			if err == nil || calls != tc.wantCalls {
				t.Fatalf("unexpected retry count: calls=%d error=%v", calls, err)
			}
			if tc.cancel && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("retry wait ignored deadline: %v", err)
			}
			if strings.Contains(tc.name, "retry-after") && !tc.cancel && !strings.Contains(err.Error(), "exceeds") {
				t.Fatalf("long Retry-After was not surfaced: %v", err)
			}
		})
	}
}

func TestQueuedRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 8, 20, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"", 0}, {"invalid", 0}, {"-1", 0}, {"0", 0}, {" 12 ", 12 * time.Second},
		{"60", time.Minute}, {"61", 61 * time.Second},
		{now.Add(-time.Hour).Format(http.TimeFormat), 0},
		{now.Add(30 * time.Second).Format(http.TimeFormat), 30 * time.Second},
		{now.Add(30 * time.Second).Format(time.RFC850), 30 * time.Second},
		{now.Add(30 * time.Second).Format(time.ANSIC), 30 * time.Second},
	} {
		if got := parseQueuedRetryAfter(tc.value, now); got != tc.want {
			t.Errorf("Retry-After %q: got %s, want %s", tc.value, got, tc.want)
		}
	}
}

func TestQueuedSubmitRetriesDoNotRepeatUploads(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		for _, mode := range []string{"queued", "managed-policy", "managed-fallback"} {
			t.Run(fmt.Sprintf("%s/%s", method, mode), func(t *testing.T) {
				services := newMockIngestServices(t, method)
				var submits [][]byte
				var uploadRequests atomic.Int32
				var firstSubmitUploads int32
				baseTransport := services.dm.Client().Transport.(*http.Transport).Clone()
				t.Cleanup(baseTransport.CloseIdleConnections)
				transport := endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
					if strings.HasPrefix(r.URL.String(), services.storage.URL) {
						uploadRequests.Add(1)
					}
					if r.Method == http.MethodPost && r.URL.Path == "/v1/rest/ingestion/queued/db/table" {
						body, err := io.ReadAll(r.Body)
						if err != nil {
							return nil, err
						}
						r.Body.Close()
						submits = append(submits, body)
						if len(submits) == 1 {
							firstSubmitUploads = uploadRequests.Load()
							return &http.Response{StatusCode: 503, Header: make(http.Header), Request: r,
								Body: io.NopCloser(strings.NewReader(`{"error":{"@permanent":false}}`))}, nil
						}
						r.Body = io.NopCloser(bytes.NewReader(body))
					}
					return baseTransport.RoundTrip(r)
				})
				opts := []ClientOption{
					WithTokenProvider(func(context.Context) (string, error) { return "mock-kusto-token", nil }),
					WithUploadMethod(method),
					WithHTTPClient(&http.Client{Transport: transport}),
					WithQueuedSubmitRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 2)),
				}
				var client IngestClient
				var err error
				if mode == "queued" {
					client, err = NewQueuedClient(services.dm.URL, opts...)
				} else {
					p := policy.ManagedStreamingPolicy(policy.NewDefaultManagedStreamingPolicy(
						policy.WithPolicyRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 1))))
					if mode == "managed-policy" {
						p = forceQueuedStreamingPolicy{p}
					}
					opts = append(opts, withManagedStreamingPolicy(p))
					opts = append(opts, WithDMURL(services.dm.URL))
					client, err = NewManagedStreamingClient(services.engine.URL, opts...)
				}
				if err != nil {
					t.Fatal(err)
				}
				defer client.Close()
				response, err := client.FromReader(context.Background(), strings.NewReader("a,b\n1,2\n"),
					Database("db"), Table("table"), IngestionMappingRef("mapping", CSV))
				if err != nil || response == nil || response.Kind != ingestoptions.IngestKindQueued {
					t.Fatalf("queued path did not succeed: response=%+v error=%v", response, err)
				}
				if len(submits) != 2 || !bytes.Equal(submits[0], submits[1]) {
					t.Fatal("queued retry did not reuse the identical request")
				}
				if firstSubmitUploads == 0 || uploadRequests.Load() != firstSubmitUploads {
					t.Fatal("submission retry repeated the storage upload")
				}
				services.mu.Lock()
				defer services.mu.Unlock()
				if len(services.blobs) != 1 || len(services.submissions) != 1 {
					t.Fatalf("expected one uploaded file and one accepted submission, got %d and %d",
						len(services.blobs), len(services.submissions))
				}
			})
		}
	}
}

func TestQueuedSubmitRejectsNilRetryPolicy(t *testing.T) {
	var typedNil *ingestoptions.SimpleRetryPolicy
	for _, retryPolicy := range []ingestoptions.IngestRetryPolicy{nil, typedNil} {
		for _, managed := range []bool{false, true} {
			var err error
			if managed {
				_, err = NewManagedStreamingClient("https://cluster.kusto.windows.net",
					WithQueuedSubmitRetryPolicy(retryPolicy))
			} else {
				_, err = NewQueuedClient("https://ingest-cluster.kusto.windows.net", WithQueuedSubmitRetryPolicy(retryPolicy))
			}
			if err == nil || !strings.Contains(err.Error(), "retry policy cannot be nil") {
				t.Fatalf("nil retry policy was accepted: %v", err)
			}
		}
	}
}

func TestQueuedSubmitRetriesExistingSources(t *testing.T) {
	for _, count := range []int{1, 2} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			var requests [][]byte
			client, err := NewQueuedClient("https://ingest-cluster.kusto.windows.net",
				WithQueuedSubmitRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 2)),
				WithHTTPClient(&http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
					status, body := 200, `{"ingestionSettings":{"maxBlobsPerBatch":70}}`
					switch r.URL.Path {
					case "/v1/rest/ingestion/configuration":
					case "/v1/rest/ingestion/queued/db/table":
						data, err := io.ReadAll(r.Body)
						if err != nil {
							return nil, err
						}
						r.Body.Close()
						requests = append(requests, data)
						body = `{"ingestionOperationId":"accepted"}`
						if len(requests) == 1 {
							status, body = 429, "Too many requests"
						}
					default:
						t.Errorf("existing source unexpectedly uploaded or fetched: %s", r.URL.Path)
						status, body = 400, "Unexpected request"
					}
					return &http.Response{StatusCode: status, Header: make(http.Header), Request: r,
						Body: io.NopCloser(strings.NewReader(body))}, nil
				})}))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			sources := make([]*ingestoptions.BlobSource, count)
			for i := range sources {
				sources[i], err = ingestoptions.NewBlobSource(
					fmt.Sprintf("https://storage.blob.core.windows.net/c/%d.csv?sig=test", i), ingestoptions.FormatCSV)
				if err != nil {
					t.Fatal(err)
				}
			}
			var response *ingestoptions.ExtendedIngestResponse
			if count == 1 {
				response, err = client.FromFile(context.Background(), sources[0].BlobPath(), Database("db"), Table("table"), EnableTracking())
			} else {
				response, err = client.IngestBlobs(context.Background(), sources, Database("db"), Table("table"), EnableTracking())
			}
			if err != nil || response == nil || response.Response.OperationID != "accepted" {
				t.Fatalf("existing sources failed: response=%+v error=%v", response, err)
			}
			if len(requests) != 2 || !bytes.Equal(requests[0], requests[1]) {
				t.Fatal("retry changed the existing-source submission")
			}
			var request ingestRequest
			if err := json.Unmarshal(requests[0], &request); err != nil || len(request.Blobs) != count {
				t.Fatalf("incorrect source batch: %+v error=%v", request, err)
			}
			if !request.Properties.EnableTracking {
				t.Fatal("operation-ID submission must enable tracking")
			}
			if count > 1 {
				for i, blob := range request.Blobs {
					if blob.URL != sources[i].BlobPath() || blob.SourceID != sources[i].SourceID().String() {
						t.Fatalf("retry changed source identity: %+v", blob)
					}
				}
			}
		})
	}
}

func TestQueuedSubmitDoesNotRetryRedirectFailure(t *testing.T) {
	calls := 0
	client := queuedSubmitTestClient(endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		r.Body.Close()
		return &http.Response{StatusCode: http.StatusTemporaryRedirect, Request: r,
			Header: http.Header{"Location": []string{"https://other.kusto.windows.net/redirect"}},
			Body:   io.NopCloser(strings.NewReader(""))}, nil
	}))
	client.apiClient.baseClient.HTTPClient().CheckRedirect = func(*http.Request, []*http.Request) error {
		return &net.OpError{Op: "dial", Err: errors.New("redirect refused")}
	}
	_, err := client.submitWithRetries(context.Background(), "db", "table", &ingestRequest{})
	if err == nil || calls != 1 || !strings.Contains(err.Error(), "OperationId unknown") {
		t.Fatalf("dial error after an HTTP response was resubmitted: calls=%d error=%v", calls, err)
	}
}

func TestQueuedSubmitErrorsRedactURLs(t *testing.T) {
	client := queuedSubmitTestClient(endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
		r.Body.Close()
		return &http.Response{StatusCode: 400, Header: make(http.Header), Request: r,
			Body: io.NopCloser(strings.NewReader(`{"error":{"message":"Cannot read https://storage.blob.core.windows.net/c/file?sig=secret-token&sp=r","@permanent":true}}`))}, nil
	}))
	_, err := client.submitWithRetries(context.Background(), "db", "table", &ingestRequest{})
	if err == nil || strings.Contains(err.Error(), "secret-token") || !strings.Contains(err.Error(), "Cannot read") {
		t.Fatalf("submit error did not preserve context and redact SAS: %v", err)
	}
}
