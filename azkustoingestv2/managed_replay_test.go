// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/policy"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/testutil"
)

type managedReplayPolicy struct {
	policy.ManagedStreamingPolicy
	sources []ingestoptions.IngestionSource
}

func (p *managedReplayPolicy) StreamingErrorCallback(source ingestoptions.IngestionSource, database, table string, details policy.ManagedStreamingRequestFailureDetails) {
	p.sources = append(p.sources, source)
	p.ManagedStreamingPolicy.StreamingErrorCallback(source, database, table, details)
}

func (p *managedReplayPolicy) StreamingSuccessCallback(source ingestoptions.IngestionSource, database, table string, details policy.ManagedStreamingRequestSuccessDetails) {
	p.sources = append(p.sources, source)
	p.ManagedStreamingPolicy.StreamingSuccessCallback(source, database, table, details)
}

func TestManagedStreamingReplaysPayload(t *testing.T) {
	for _, tc := range []struct {
		name         string
		file         bool
		offset       bool
		failures     int
		status       int
		queued       bool
		large        bool
		compressed   bool
		dontCompress bool
	}{
		{name: "non-seekable-retry", failures: 1, status: http.StatusInternalServerError},
		{name: "non-seekable-retry-exhaustion", failures: 2, status: http.StatusInternalServerError, queued: true},
		{name: "file-retry-exhaustion", file: true, failures: 2, status: http.StatusInternalServerError, queued: true},
		{name: "file-retry", file: true, failures: 1, status: http.StatusInternalServerError},
		{name: "initial-stream-offset", offset: true, failures: 2, status: http.StatusInternalServerError, queued: true},
		{name: "initial-file-offset", file: true, offset: true, failures: 2, status: http.StatusInternalServerError, queued: true},
		{name: "already-compressed-fallback", compressed: true, failures: 2, status: http.StatusInternalServerError, queued: true},
		{name: "dont-compress-fallback", dontCompress: true, failures: 2, status: http.StatusInternalServerError, queued: true},
		{name: "large-non-seekable-prefix", large: true, queued: true, dontCompress: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := []byte("name\nAlice\n")
			if tc.large {
				payload = bytes.Repeat([]byte("x"), int(ingestoptions.StreamingMaxRequestBodySize)+512)
			}
			input := payload
			if tc.compressed {
				var compressed bytes.Buffer
				writer := gzip.NewWriter(&compressed)
				if _, err := writer.Write(payload); err != nil {
					t.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					t.Fatal(err)
				}
				input = compressed.Bytes()
			}
			const prefix = "skip these bytes\n"
			if tc.offset {
				input = append([]byte(prefix), input...)
			}
			var source ingestoptions.LocalSource
			if tc.file {
				path := filepath.Join(t.TempDir(), "data.csv")
				if err := os.WriteFile(path, input, 0600); err != nil {
					t.Fatal(err)
				}
				source = ingestoptions.NewFileSource(path, ingestoptions.FormatUnknown)
			} else {
				var reader io.ReadCloser = io.NopCloser(bytes.NewReader(input))
				if tc.offset {
					reader = managedReplayReader{bytes.NewReader(input)}
				}
				var opts []ingestoptions.StreamSourceOption
				if tc.compressed {
					opts = append(opts, ingestoptions.WithStreamCompression(ingestoptions.CompressionGZip))
				}
				if tc.dontCompress {
					opts = append(opts, ingestoptions.DontCompress())
				}
				source = ingestoptions.NewStreamSource(reader, ingestoptions.FormatUnknown, opts...)
			}
			var fileHandle *os.File
			if tc.file {
				stream, err := source.Data()
				if err != nil {
					t.Fatal(err)
				}
				fileHandle = stream.(*os.File)
			}
			t.Cleanup(func() { _ = source.Close() })
			if tc.offset {
				reader, err := source.Data()
				if err != nil {
					t.Fatal(err)
				}
				if _, err := reader.(io.Seeker).Seek(int64(len(prefix)), io.SeekStart); err != nil {
					t.Fatal(err)
				}
			}

			var mu sync.Mutex
			var attempts, submissions int
			var uploaded []byte
			var server *httptest.Server
			server = testutil.NewTLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				switch {
				case strings.HasPrefix(r.URL.Path, "/v1/rest/ingest/"):
					attempts++
					var body io.Reader = r.Body
					if r.Header.Get("Content-Encoding") != "gzip" {
						if !tc.dontCompress {
							t.Error("streaming request is missing gzip encoding")
						}
					} else {
						reader, err := gzip.NewReader(r.Body)
						if err != nil {
							t.Error(err)
							w.WriteHeader(http.StatusBadRequest)
							return
						}
						defer reader.Close()
						body = reader
					}
					data, err := io.ReadAll(body)
					if err != nil || !bytes.Equal(data, payload) {
						t.Errorf("streaming attempt %d did not contain the complete payload: size=%d, err=%v", attempts, len(data), err)
					}
					if r.URL.Query().Get("streamFormat") != "csv" {
						t.Error("streaming format was not preserved")
					}
					w.Header().Set("Content-Type", "application/json")
					if attempts <= tc.failures {
						w.WriteHeader(tc.status)
						_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{
							"code": "Failure", "message": "temporary streaming failure",
							"@permanent": false,
						}})
					} else {
						_, _ = io.WriteString(w, `{}`)
					}
				case r.URL.Path == "/v1/rest/ingestion/configuration":
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{
						"containerSettings": map[string]any{
							"lakeFolders": []map[string]string{{"path": server.URL + "/workspace/lakehouse/Files/Ingestions"}},
						},
						"ingestionSettings": map[string]int{"maxBlobsPerBatch": 70},
					})
				case r.URL.Path == "/v1/rest/ingestion/queued/db/table":
					submissions++
					var request ingestRequest
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
					}
					if request.Properties.Format != "csv" || len(request.Blobs) != 1 {
						t.Errorf("unexpected DM request: %+v", request)
					} else if request.Blobs[0].SourceID != source.SourceID().String() {
						t.Error("source ID was changed")
					}
					if len(uploaded) == 0 {
						t.Error("DM API was called before upload")
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"ingestionOperationId":"fallback-operation"}`)
				case r.URL.Query().Get("action") == "append":
					data, err := io.ReadAll(r.Body)
					if err != nil {
						t.Error(err)
					}
					uploaded = append(uploaded, data...)
					w.WriteHeader(http.StatusAccepted)
				case r.URL.Query().Get("action") == "flush":
					position, err := strconv.ParseInt(r.URL.Query().Get("position"), 10, 64)
					if err != nil || position != int64(len(uploaded)) {
						t.Errorf("flush position = %q, want %d uploaded bytes", r.URL.Query().Get("position"), len(uploaded))
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					w.WriteHeader(http.StatusOK)
				case r.URL.Query().Get("resource") == "file":
					w.WriteHeader(http.StatusCreated)
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			p := &managedReplayPolicy{ManagedStreamingPolicy: policy.NewDefaultManagedStreamingPolicy(
				policy.WithPolicyRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 2)),
			)}
			client, err := NewManagedStreamingClient(server.URL, server.URL,
				WithHTTPClient(server.Client()), withManagedStreamingPolicy(p))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			t.Cleanup(client.queuedClient.configCache.Close)
			response, err := client.ingestSource(context.Background(), "db", "table", source, nil)
			if err != nil {
				t.Fatal(err)
			}
			if fileHandle != nil {
				var b [1]byte
				if _, err := fileHandle.Read(b[:]); !errors.Is(err, os.ErrClosed) {
					t.Fatalf("managed ingestion did not close its file after retries/fallback: %v", err)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			wantAttempts := tc.failures
			wantKind := ingestoptions.IngestKindQueued
			if !tc.queued {
				wantAttempts++
				wantKind = ingestoptions.IngestKindStreaming
			}
			if attempts != wantAttempts || response.Kind != wantKind {
				t.Fatalf("got %d attempts and kind %v; want %d and %v", attempts, response.Kind, wantAttempts, wantKind)
			}
			for _, callbackSource := range p.sources {
				if callbackSource != source {
					t.Error("policy callback did not receive the original source")
				}
			}
			if !tc.queued {
				if submissions != 0 || len(uploaded) != 0 {
					t.Fatal("successful streaming unexpectedly used the queued path")
				}
				return
			}
			if submissions != 1 || response.Response.OperationID != "fallback-operation" {
				t.Fatalf("expected one successful DM submission, got %d and %+v", submissions, response)
			}
			got := uploaded
			if !tc.dontCompress {
				reader, err := gzip.NewReader(bytes.NewReader(uploaded))
				if err != nil {
					t.Fatal(err)
				}
				got, err = io.ReadAll(reader)
				_ = reader.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("fallback upload differs: got %d bytes, want %d", len(got), len(payload))
			}
		})
	}
}

func TestManagedStreamingReadFailureDoesNotSubmit(t *testing.T) {
	want := errors.New("source read failed")
	server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("read failure must not submit a request: %s", r.URL)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	client, err := NewManagedStreamingClient(server.URL, server.URL)
	if err != nil {
		t.Fatal(err)
	}

	defer client.Close()
	t.Cleanup(client.queuedClient.configCache.Close)
	source := ingestoptions.NewStreamSource(io.NopCloser(iotest.ErrReader(want)), ingestoptions.FormatCSV)
	_, err = client.ingestSource(context.Background(), "db", "table", source, nil)
	if !errors.Is(err, want) {
		t.Fatalf("expected source read failure, got %v", err)
	}
}

func TestManagedStreamingCancellationDoesNotFallBack(t *testing.T) {
	for _, tc := range []struct {
		name      string
		file      bool
		leaveOpen bool
	}{
		{name: "file", file: true},
		{name: "stream-close"},
		{name: "stream-open", leaveOpen: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasPrefix(r.URL.Path, "/v1/rest/ingest/") {
					t.Errorf("canceled ingestion must not use the queued path: %s", r.URL)
				}
				_, _ = io.Copy(io.Discard, r.Body)
				cancel()
				w.WriteHeader(http.StatusInternalServerError)
			}))
			defer server.Close()
			client, err := NewManagedStreamingClient(server.URL, server.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			t.Cleanup(client.queuedClient.configCache.Close)
			source := newTestLocalSource(t, tc.file, []byte("name\nAlice\n"), tc.leaveOpen)
			_, err = client.ingestSource(ctx, "db", "table", source, nil)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context cancellation, got %v", err)
			}
		})
	}
}

func TestManagedBlobSizeRouting(t *testing.T) {
	const threshold int64 = 4 * 1024 * 1024
	const azureBlob = "https://account.blob.core.windows.net/container/data.csv"
	for _, tc := range []struct {
		name            string
		uri             string
		size            int64
		known           bool
		compression     *ingestoptions.CompressionType
		wantCompression *ingestoptions.CompressionType
		format          ingestoptions.DataFormat
		queued          bool
		skipFetch       bool
		policyQueue     bool
		fromFile        bool
		headTarget      string
		headAuth        string
	}{
		{name: "gzip-boundary", uri: azureBlob + ".gz?sig=test-sas", size: threshold},
		{name: "gzip-above-boundary", uri: azureBlob + ".gz?sig=test-sas", size: threshold + 1, queued: true},
		{name: "zip-above-boundary", uri: azureBlob + ".zip?sig=test-sas", size: threshold + 1, queued: true},
		{name: "uncompressed-estimated-boundary", uri: azureBlob + "?sig=test-sas", size: threshold * 11},
		{name: "uncompressed-integer-estimation", uri: azureBlob + "?sig=test-sas", size: threshold*11 + 10},
		{name: "uncompressed-above-boundary", uri: azureBlob + "?sig=test-sas", size: (threshold + 1) * 11, queued: true},
		{name: "explicit-compression", uri: azureBlob + "?sig=test-sas", size: threshold + 1,
			compression: blobCompression(ingestoptions.CompressionGZip), queued: true},
		{name: "explicit-no-compression", uri: azureBlob + ".gz?sig=test-sas", size: threshold + 1,
			compression: blobCompression(ingestoptions.CompressionNone)},
		{name: "known-compressed-size", uri: azureBlob + ".gz?sig=test-sas", size: threshold + 1, known: true, queued: true},
		{name: "known-uncompressed-size", uri: azureBlob + "?sig=test-sas", size: (threshold + 1) * 11, known: true, queued: true},
		{name: "shared-key-size", uri: azureBlob + ";a2V5", size: (threshold + 1) * 11, queued: true,
			headAuth: "shared-key", headTarget: "/container/data.csv"},
		{name: "shared-key-compressed-size", uri: azureBlob + ".gz;a2V5", size: threshold + 1, queued: true,
			headAuth: "shared-key", headTarget: "/container/data.csv.gz"},
		{name: "non-azure-unknown", uri: "https://storage.example/container/data.csv.gz", skipFetch: true},
		{name: "managed-identity-unknown", uri: azureBlob + ";managed_identity=system", skipFetch: true},
		{name: "token-unknown", uri: azureBlob + ";token=storage-token", skipFetch: true},
		{name: "known-service-authenticated-size", uri: azureBlob + ";token=storage-token",
			compression: blobCompression(ingestoptions.CompressionGZip), size: threshold + 1, known: true, queued: true},
		{name: "known-inferred-service-authenticated-size", uri: azureBlob + ".gz;managed_identity=system",
			size: threshold + 1, known: true, queued: true},
		{name: "encoded-semicolon-gzip", uri: "https://storage.example/data%3B2026.json.gz",
			size: 5 * 1024 * 1024, known: true, queued: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "encoded-semicolon-zip", uri: "https://storage.example/data%3b2026.json.ZIP",
			size: 5 * 1024 * 1024, known: true, queued: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionZip)},
		{name: "encoded-semicolon-gzip-alias", uri: "https://storage.example/data%3B2026.json.GZIP",
			size: 5 * 1024 * 1024, known: true, queued: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "encoded-semicolon-encoded-extension", uri: "https://storage.example/data%3B2026%2Ejson%2Egz",
			size: 5 * 1024 * 1024, known: true, queued: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "encoded-semicolon-token", uri: "https://storage.example/data%3B2026.json.gz;token=first;second",
			size: 5 * 1024 * 1024, known: true, queued: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "encoded-semicolon-managed-identity", uri: "https://storage.example/data%3B2026.json.gz;managed_identity=system",
			size: 5 * 1024 * 1024, known: true, queued: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "encoded-semicolon-query", uri: "https://storage.example/data%3B2026.json.gz?sig=test-sas",
			size: 5 * 1024 * 1024, known: true, queued: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "encoded-semicolon-uncompressed", uri: "https://storage.example/data%3B2026.json",
			size: 5 * 1024 * 1024, known: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionNone)},
		{name: "encoded-semicolon-explicit-none", uri: "https://storage.example/data%3B2026.json.gz",
			size: 5 * 1024 * 1024, known: true, format: ingestoptions.FormatJSON,
			compression: blobCompression(ingestoptions.CompressionNone), wantCompression: blobCompression(ingestoptions.CompressionNone)},
		{name: "encoded-semicolon-explicit-zip", uri: "https://storage.example/data%3B2026.json.gz",
			size: 5 * 1024 * 1024, known: true, queued: true, format: ingestoptions.FormatJSON,
			compression: blobCompression(ingestoptions.CompressionZip), wantCompression: blobCompression(ingestoptions.CompressionZip)},
		{name: "encoded-semicolon-below-boundary", uri: "https://storage.example/data%3B2026.json.gz",
			size: threshold - 1, known: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "encoded-semicolon-boundary", uri: "https://storage.example/data%3B2026.json.gz",
			size: threshold, known: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "encoded-semicolon-above-boundary", uri: "https://storage.example/data%3B2026.json.gz",
			size: threshold + 1, known: true, queued: true, format: ingestoptions.FormatJSON,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-encoded-gzip", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.gz",
			size: 5 * 1024 * 1024, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "anonymous", headTarget: "/container/data%3B2026.json.gz",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-encoded-zip", uri: "https://account.blob.core.windows.net/container/data%3b2026.json.ZIP",
			size: 5 * 1024 * 1024, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "anonymous", headTarget: "/container/data%3b2026.json.ZIP",
			wantCompression: blobCompression(ingestoptions.CompressionZip)},
		{name: "auto-encoded-gzip-alias", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.GZIP",
			size: 5 * 1024 * 1024, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "anonymous", headTarget: "/container/data%3B2026.json.GZIP",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-encoded-extension", uri: "https://account.blob.core.windows.net/container/data%3B2026%2Ejson%2Egz",
			size: 5 * 1024 * 1024, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "anonymous", headTarget: "/container/data%3B2026%2Ejson%2Egz",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-encoded-shared-key", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.gz;a2V5",
			size: 5 * 1024 * 1024, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "shared-key", headTarget: "/container/data%3B2026.json.gz",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-encoded-path-and-key", uri: "https://account.blob.core.windows.net/container/folder%2Fdata%3B2026.json.gz;%2B%2F8%3D",
			size: 5 * 1024 * 1024, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "shared-key", headTarget: "/container/folder%2Fdata%3B2026.json.gz",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-shared-key-literal-plus", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.gz;+/8%3D",
			size: 5 * 1024 * 1024, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "shared-key", headTarget: "/container/data%3B2026.json.gz",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-shared-key-encoded-path", uri: "https://account.blob.core.windows.net/container/folder%2Fdata%252Ejson.gz;a2V5",
			size: 5 * 1024 * 1024, queued: true, fromFile: true,
			headAuth: "shared-key", headTarget: "/container/folder%2Fdata%252Ejson.gz",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-encoded-sas", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.gz?sig=test-sas&sr=b",
			size: 5 * 1024 * 1024, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headTarget:      "/container/data%3B2026.json.gz?sig=test-sas&sr=b",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-literal-semicolon-sas", uri: "https://account.blob.core.windows.net/container/data;2026.json.gz?sig=test-sas",
			size: 5 * 1024 * 1024, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headTarget:      "/container/data;2026.json.gz?sig=test-sas",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-double-encoded-semicolon", uri: "https://account.blob.core.windows.net/container/data%253B2026.json.gz",
			size: 5 * 1024 * 1024, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "anonymous", headTarget: "/container/data%253B2026.json.gz",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-encoded-uncompressed", uri: "https://account.blob.core.windows.net/container/data%3B2026.json",
			size: 5 * 1024 * 1024, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "anonymous", headTarget: "/container/data%3B2026.json",
			wantCompression: blobCompression(ingestoptions.CompressionNone)},
		{name: "auto-encoded-explicit-none", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.gz",
			size: 5 * 1024 * 1024, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "anonymous", headTarget: "/container/data%3B2026.json.gz",
			compression: blobCompression(ingestoptions.CompressionNone), wantCompression: blobCompression(ingestoptions.CompressionNone)},
		{name: "auto-encoded-boundary", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.gz",
			size: threshold, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "anonymous", headTarget: "/container/data%3B2026.json.gz",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "auto-encoded-above-boundary", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.gz",
			size: threshold + 1, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			headAuth: "anonymous", headTarget: "/container/data%3B2026.json.gz",
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "public-known-size-skips-encoded-lookup", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.gz",
			size: 5 * 1024 * 1024, known: true, queued: true, format: ingestoptions.FormatJSON, fromFile: true,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "public-encoded-token-skips-lookup", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.gz;token=service-token",
			skipFetch: true, format: ingestoptions.FormatJSON, fromFile: true,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "public-encoded-managed-identity-skips-lookup", uri: "https://account.blob.core.windows.net/container/data%3B2026.json.gz;managed_identity=system",
			skipFetch: true, format: ingestoptions.FormatJSON, fromFile: true,
			wantCompression: blobCompression(ingestoptions.CompressionGZip)},
		{name: "queued-policy-skips-properties", uri: azureBlob + "?sig=test-sas", skipFetch: true, policyQueue: true, queued: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var opts []ingestoptions.BlobSourceOption
			if tc.compression != nil {
				opts = append(opts, ingestoptions.WithBlobCompression(*tc.compression))
			}
			source, err := ingestoptions.NewBlobSource(tc.uri, ingestoptions.FormatUnknown, opts...)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantCompression != nil && source.CompressionType() != *tc.wantCompression {
				t.Errorf("compression = %v, want %v", source.CompressionType(), *tc.wantCompression)
			}
			wantFormat := tc.format
			if wantFormat == ingestoptions.FormatUnknown {
				wantFormat = ingestoptions.FormatCSV
			}
			if tc.known {
				source.BlobExactSize = tc.size
			}
			heads, streamed, queued := 0, 0, 0
			httpClient := &http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
				status, body := http.StatusOK, "{}"
				headers := make(http.Header)
				if r.URL.Host == "account.blob.core.windows.net" {
					heads++
					if r.Method != http.MethodHead || r.Header.Get("Authorization") == "Bearer kusto-token" {
						t.Errorf("invalid storage properties request: method=%s headers=%v", r.Method, r.Header)
					}
					if tc.headTarget != "" && r.URL.RequestURI() != tc.headTarget {
						t.Errorf("HEAD target = %q, want %q", r.URL.RequestURI(), tc.headTarget)
					}
					switch tc.headAuth {
					case "shared-key":
						if !strings.HasPrefix(r.Header.Get("Authorization"), "SharedKey account:") {
							t.Error("shared key was not applied exclusively as storage authentication")
						}
					case "anonymous":
						if r.Header.Get("Authorization") != "" {
							t.Error("public blob properties request acquired authentication")
						}
					default:
						if r.Header.Get("Authorization") != "" || r.URL.Query().Get("sig") != "test-sas" {
							t.Error("properties request did not retain SAS-only authentication")
						}
					}
					headers.Set("Content-Length", strconv.FormatInt(tc.size, 10))
				} else {
					if r.Header.Get("Authorization") != "Bearer kusto-token" {
						t.Error("Kusto request lost its authentication")
					}
					switch r.URL.Path {
					case "/v1/rest/ingestion/configuration":
						body = `{"ingestionSettings":{"maxBlobsPerBatch":70}}`
					case "/v1/rest/ingest/db/table":
						streamed++
						var payload map[string]string
						if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
							return nil, err
						}
						if payload["SourceUri"] != tc.uri || r.Header.Get("Content-Encoding") != "" ||
							r.URL.Query().Get("streamFormat") != string(wantFormat) {
							t.Error("streaming changed the blob URI, format, or compressed its JSON body")
						}
					case "/v1/rest/ingestion/queued/db/table":
						queued++
						var payload ingestRequest
						if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
							return nil, err
						}
						if len(payload.Blobs) != 1 || payload.Blobs[0].URL != tc.uri ||
							payload.Blobs[0].SourceID != source.SourceID().String() ||
							payload.Blobs[0].RawSize != source.BlobExactSize ||
							payload.Properties.Format != string(wantFormat) ||
							payload.Properties.IngestionMappingRef != "CSVMapping" {
							t.Error("size routing changed queued source metadata or mapping")
						}
						body = `{"ingestionOperationId":"queued-operation"}`
					default:
						t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					}
				}
				if r.Body != nil {
					if err := r.Body.Close(); err != nil {
						return nil, err
					}
				}
				return &http.Response{StatusCode: status, Header: headers,
					Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})}
			client, err := NewManagedStreamingClient("https://ingest-test.kusto.windows.net", "https://test.kusto.windows.net",
				WithHTTPClient(httpClient),
				WithTokenProvider(func(context.Context) (string, error) { return "kusto-token", nil }))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			if tc.policyQueue {
				client.policy = forceQueuedStreamingPolicy{client.policy}
			}
			props := &ingestoptions.IngestRequestProperties{IngestionMappingRef: "CSVMapping"}
			var response *ingestoptions.ExtendedIngestResponse
			if tc.fromFile {
				options := []FileOption{Database("db"), Table("table"), WithSourceID(source.SourceID()), RequestProperties(props)}
				if tc.compression != nil {
					options = append(options, CompressionType(*tc.compression))
				}
				if tc.known {
					options = append(options, RawDataSize(tc.size))
				}
				response, err = client.FromFile(t.Context(), tc.uri, options...)
			} else {
				response, err = client.ingestSource(t.Context(), "db", "table", source, props)
			}
			if err != nil {
				t.Fatal(err)
			}
			wantHeads := 1
			if tc.known || tc.skipFetch {
				wantHeads = 0
			}
			wantKind, wantStreamed, wantQueued := ingestoptions.IngestKindStreaming, 1, 0
			if tc.queued {
				wantKind, wantStreamed, wantQueued = ingestoptions.IngestKindQueued, 0, 1
			}
			if response.Kind != wantKind || heads != wantHeads || streamed != wantStreamed || queued != wantQueued {
				t.Fatalf("kind=%v heads=%d streamed=%d queued=%d; want %v %d %d %d",
					response.Kind, heads, streamed, queued, wantKind, wantHeads, wantStreamed, wantQueued)
			}
			if !tc.fromFile && !tc.known && source.BlobExactSize != 0 {
				t.Error("blob size lookup mutated the caller's source")
			}
		})
	}
}

func blobCompression(value ingestoptions.CompressionType) *ingestoptions.CompressionType {
	return &value
}

func TestBlobSourceRejectsMalformedURI(t *testing.T) {
	source, err := ingestoptions.NewBlobSource("https://account.blob.core.windows.net/container/%zz", ingestoptions.FormatCSV)
	if source != nil || err == nil {
		t.Fatalf("malformed blob URI returned success: source=%v err=%v", source, err)
	}
}

func TestManagedBlobSizeFetchFailuresDoNotIngest(t *testing.T) {
	for _, scenario := range []string{"forbidden", "missing-length", "cancel-before-fetch", "cancel-during-fetch", "invalid-path", "invalid-shared-key", "invalid-empty-object"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			heads, ingests := 0, 0
			httpClient := &http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodHead {
					ingests++
					return nil, errors.New("unexpected ingestion after size-fetch failure")
				}
				heads++
				if scenario == "cancel-during-fetch" {
					cancel()
					return nil, ctx.Err()
				}
				status := http.StatusOK
				if scenario == "forbidden" {
					status = http.StatusForbidden
				}
				return &http.Response{StatusCode: status, Header: make(http.Header),
					Body: http.NoBody, Request: r}, nil
			})}
			client, err := NewManagedStreamingClient("https://ingest-test.kusto.windows.net", "https://test.kusto.windows.net",
				WithHTTPClient(httpClient))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			uri := "https://account.blob.core.windows.net/container/data.csv?sig=test-sas"
			if scenario == "invalid-path" {
				uri = "https://account.blob.core.windows.net/container"
			} else if scenario == "invalid-shared-key" {
				uri = "https://account.blob.core.windows.net/container/data%3B2026.csv.gz;not-base64"
			} else if scenario == "invalid-empty-object" {
				uri = "https://account.blob.core.windows.net/container/;a2V5"
			}
			source, err := ingestoptions.NewBlobSource(uri, ingestoptions.FormatCSV)
			if err != nil {
				t.Fatal(err)
			}
			if scenario == "cancel-before-fetch" {
				cancel()
			}
			response, err := client.ingestSource(ctx, "db", "table", source, nil)
			if response != nil || err == nil || ingests != 0 {
				t.Fatalf("size-fetch failure returned success or ingested: response=%v err=%v ingests=%d",
					response, err, ingests)
			}
			if strings.HasPrefix(scenario, "cancel-") && !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation was not preserved: %v", err)
			}
			if scenario == "forbidden" {
				var storageErr *azcore.ResponseError
				if !errors.As(err, &storageErr) || storageErr.StatusCode != http.StatusForbidden {
					t.Fatalf("storage error was not preserved: %v", err)
				}
			}
			wantHeads := 1
			if scenario == "cancel-before-fetch" || strings.HasPrefix(scenario, "invalid-") {
				wantHeads = 0
			}
			if heads != wantHeads {
				t.Fatalf("properties requests=%d, want %d", heads, wantHeads)
			}
		})
	}
}
