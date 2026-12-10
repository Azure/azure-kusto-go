// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package etoe

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Azure/azure-kusto-go/azkustoingestv2"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/utils"
)

func TestQueuedSubmitRetryE2E(t *testing.T) {
	env := newEnvironment(t, false)
	base := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(base.CloseIdleConnections)
	transport := &queuedSubmitRetryTransport{
		base: base,
		path: "/v1/rest/ingestion/queued/" + url.PathEscape(env.database) + "/" + url.PathEscape(env.table),
	}
	opts := append([]azkustoingestv2.ClientOption(nil), env.options...)
	opts = append(opts,
		azkustoingestv2.WithUploadMethod(ingestoptions.UploadMethodStorage),
		azkustoingestv2.WithHTTPClient(&http.Client{Transport: transport, Timeout: 30 * time.Second}),
		azkustoingestv2.WithQueuedSubmitRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 2)),
	)
	client, err := azkustoingestv2.NewQueuedClient(env.dmURL, opts...)
	if err != nil {
		t.Fatal(utils.SafeError(err))
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("closing retry E2E client: %v", utils.SafeError(err))
		}
	})
	sourceID := uuid.New()
	response, err := client.FromReader(env.ctx, strings.NewReader("1,first\n2,second\n3,third\n"),
		azkustoingestv2.FileFormat(azkustoingestv2.CSV),
		azkustoingestv2.WithSourceID(sourceID),
		azkustoingestv2.FlushImmediately(), azkustoingestv2.EnableTracking())
	if err != nil || response == nil || response.Kind != ingestoptions.IngestKindQueued {
		t.Fatalf("queued submission failed: response=%+v error=%v", response, utils.SafeError(err))
	}
	transport.mu.Lock()
	attempts := append([]queuedSubmitAttempt(nil), transport.attempts...)
	forwarded := transport.forwarded
	transport.mu.Unlock()
	if len(attempts) != 2 || forwarded != 1 {
		t.Fatalf("submit attempts=%d, forwarded=%d; want 2 and 1", len(attempts), forwarded)
	}
	for _, attempt := range attempts {
		if attempt.hash != attempts[0].hash || attempt.sourceID != sourceID.String() {
			t.Fatal("resubmission changed request bytes or source identity")
		}
		if attempt.uploadWrites == 0 || attempt.uploadWrites != transport.uploadWrites.Load() {
			t.Fatal("resubmission repeated or bypassed the upload")
		}
	}
	status, err := client.PollForCompletion(env.ctx, &azkustoingestv2.IngestionOperation{
		Database: env.database, Table: env.table, OperationID: response.Response.OperationID,
		IngestKind: ingestoptions.IngestKindQueued,
	}, azkustoingestv2.WithPollingInterval(time.Second), azkustoingestv2.WithPollingTimeout(time.Minute))
	if err != nil {
		t.Fatalf("waiting for accepted ingestion: %v", utils.SafeError(err))
	}
	if len(status.Details) != 1 || status.Details[0].SourceID != sourceID.String() ||
		status.Details[0].Status != "Succeeded" {
		t.Fatal("accepted operation did not succeed for the submitted source")
	}
	want := []ingestedRecord{{1, "first"}, {2, "second"}, {3, "third"}}
	env.verifyRows(t, want)
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-env.ctx.Done():
		t.Fatal(env.ctx.Err())
	case <-timer.C:
	}
	env.verifyRows(t, want)
	t.Logf("attempts=%d forwarded=%d uploadWrites=%d exactRows=%d operation=%s",
		len(attempts), forwarded, transport.uploadWrites.Load(), len(want), response.Response.OperationID)
}

type queuedSubmitAttempt struct {
	hash         [sha256.Size]byte
	sourceID     string
	uploadWrites int32
}

// Inject one transient 503 before forwarding the retry to the real DM service.
// Compare request hashes without logging request bodies or SAS URLs.
type queuedSubmitRetryTransport struct {
	base         http.RoundTripper
	path         string
	uploadWrites atomic.Int32
	mu           sync.Mutex
	attempts     []queuedSubmitAttempt
	forwarded    int
}

func (t *queuedSubmitRetryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPut || req.Method == http.MethodPatch {
		t.uploadWrites.Add(1)
	}
	if req.Method != http.MethodPost || req.URL.EscapedPath() != t.path {
		return t.base.RoundTrip(req)
	}
	body, err := io.ReadAll(req.Body)
	closeErr := req.Body.Close()
	if err != nil || closeErr != nil {
		return nil, fmt.Errorf("reading queued E2E request: %w", errors.Join(err, closeErr))
	}
	var request struct {
		Blobs []struct {
			SourceID string `json:"sourceId"`
		} `json:"blobs"`
	}
	if err := json.Unmarshal(body, &request); err != nil || len(request.Blobs) != 1 {
		return nil, errors.New("queued E2E request must contain exactly one valid source")
	}
	t.mu.Lock()
	t.attempts = append(t.attempts, queuedSubmitAttempt{
		hash: sha256.Sum256(body), sourceID: request.Blobs[0].SourceID, uploadWrites: t.uploadWrites.Load(),
	})
	first := len(t.attempts) == 1
	if !first {
		t.forwarded++
	}
	t.mu.Unlock()
	if first {
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable, Status: "503 Service Unavailable",
			Header: http.Header{"Content-Type": {"application/json"}}, Request: req,
			Body: io.NopCloser(strings.NewReader(
				`{"error":{"code":"ServiceUnavailable","message":"E2E transient submit failure","@permanent":false}}`)),
		}, nil
	}
	forward := req.Clone(req.Context())
	forward.Body = io.NopCloser(bytes.NewReader(body))
	return t.base.RoundTrip(forward)
}
