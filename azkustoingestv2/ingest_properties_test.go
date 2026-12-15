// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/policy"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/testutil"
	"github.com/google/uuid"
)

func TestQueuedOnlyOptionsRemainAvailableToQueuedAndManagedClients(t *testing.T) {
	for _, mode := range []string{"queued", "managed-streaming", "managed-fallback"} {
		t.Run(mode, func(t *testing.T) {
			cluster := newMockIngestServices(t, ingestoptions.UploadMethodStorage)
			if mode == "managed-streaming" {
				cluster.streamingStatus = http.StatusOK
			}
			client := cluster.newClient(mode != "queued")
			result, err := client.FromReader(t.Context(), strings.NewReader("Alice,30\n"),
				Database("db"), Table("table"),
				RequestProperties(&ingestoptions.IngestRequestProperties{DropByTags: []string{"old-data"}}),
				IngestionMappingRef("CSVMapping", CSV),
				FlushImmediately(), Tags([]string{"tag"}), IfNotExists(`["tag"]`),
				IgnoreFirstRecord(), EnableTracking())
			wantKind := ingestoptions.IngestKindQueued
			if mode == "managed-streaming" {
				wantKind = ingestoptions.IngestKindStreaming
			}
			if err != nil || result == nil || result.Kind != wantKind {
				t.Fatalf("expected ingestion kind %v, got result=%v err=%v", wantKind, result, err)
			}
			cluster.mu.Lock()
			defer cluster.mu.Unlock()
			if mode == "managed-streaming" {
				if len(cluster.streamed) != 1 || len(cluster.submissions) != 0 {
					t.Fatal("managed streaming did not succeed without queued fallback")
				}
				return
			}
			if mode == "managed-fallback" && len(cluster.streamed) == 0 {
				t.Fatal("managed ingestion did not attempt streaming before queued fallback")
			}
			if len(cluster.submissions) != 1 {
				t.Fatalf("queued submissions=%d, want 1", len(cluster.submissions))
			}
			props := cluster.submissions[0].Properties
			if !props.SkipBatching || !props.IgnoreFirstRecord || !props.EnableTracking ||
				!slices.Equal(props.Tags, []string{"tag", "drop-by:old-data"}) || !slices.Equal(props.IngestIfNotExists, []string{"tag"}) {
				t.Fatalf("queued-only properties were not preserved: %+v", props)
			}
		})
	}
}

func TestDeleteSourceFromFile(t *testing.T) {
	for _, mode := range []string{"queued", "streaming", "managed-streaming", "managed-fallback"} {
		for _, scenario := range []string{"delete-on-success", "keep-by-default", "keep-on-error"} {
			t.Run(mode+"/"+scenario, func(t *testing.T) {
				cluster := newMockIngestServices(t, ingestoptions.UploadMethodStorage)
				cluster.streamingStatus = http.StatusOK
				if mode == "managed-fallback" {
					cluster.streamingStatus = http.StatusServiceUnavailable
				}
				fail := scenario == "keep-on-error"
				if fail {
					cluster.rejectUploads = true
					if mode != "managed-fallback" {
						cluster.streamingStatus = http.StatusForbidden
					}
				}
				var client IngestClient
				if mode == "streaming" {
					var err error
					client, err = NewStreamingClient(cluster.engine.URL,
						WithHTTPClient(cluster.engine.Client()),
						WithTokenProvider(func(context.Context) (string, error) { return "mock-kusto-token", nil }))
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = client.Close() })
				} else {
					client = cluster.newClient(mode != "queued")
				}
				path := filepath.Join(t.TempDir(), "source.csv")
				const payload = "Alice,30\n"
				if err := os.WriteFile(path, []byte(payload), 0600); err != nil {
					t.Fatal(err)
				}
				options := []FileOption{Database("db"), Table("table"), IngestionMappingRef("CSVMapping", CSV)}
				if scenario != "keep-by-default" {
					options = append(options, DeleteSource())
				}
				result, err := client.FromFile(t.Context(), path, options...)
				if fail {
					if err == nil || result != nil {
						t.Fatalf("expected ingestion failure, got result=%v err=%v", result, err)
					}
				} else {
					wantKind := ingestoptions.IngestKindQueued
					if mode == "streaming" || mode == "managed-streaming" {
						wantKind = ingestoptions.IngestKindStreaming
					}
					if err != nil || result == nil || result.Kind != wantKind {
						t.Fatalf("expected successful %s ingestion, got result=%v err=%v", wantKind, result, err)
					}
				}
				if scenario == "delete-on-success" {
					if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("source file was not deleted: %v", err)
					}
				} else {
					data, err := os.ReadFile(path)
					if err != nil || string(data) != payload {
						t.Fatalf("source file was not preserved: data=%q err=%v", data, err)
					}
				}
			})
		}
	}
}

func TestDeleteSourceRejectsNonFileSources(t *testing.T) {
	for _, mode := range []string{"queued", "streaming", "managed"} {
		for _, input := range []string{"reader", "uri", "blobs"} {
			if input == "blobs" && mode != "queued" {
				continue
			}
			t.Run(mode+"/"+input, func(t *testing.T) {
				var calls atomic.Int32
				client := newInputValidationClient(t, mode, &calls)
				options := []FileOption{Database("db"), Table("table"), DeleteSource()}
				const uri = "https://storage.example/data.csv"
				assertInvalidInputCall(t, func() error {
					var result *ingestoptions.ExtendedIngestResponse
					var err error
					switch input {
					case "reader":
						result, err = client.FromReader(t.Context(), strings.NewReader("Alice,30\n"), options...)
					case "uri":
						result, err = client.FromFile(t.Context(), uri, options...)
					case "blobs":
						blob, blobErr := ingestoptions.NewBlobSource(uri, CSV)
						if blobErr != nil {
							t.Fatal(blobErr)
						}
						result, err = client.(*QueuedIngestClient).IngestBlobs(t.Context(), []*ingestoptions.BlobSource{blob}, options...)
					}
					if result != nil || err == nil || !strings.Contains(err.Error(), "DeleteSource") {
						t.Errorf("expected DeleteSource rejection, got result=%v err=%v", result, err)
					}
					return err
				})
				if calls.Load() != 0 {
					t.Fatal("invalid DeleteSource option reached authentication or HTTP")
				}
			})
		}
	}
}

func TestDeleteSourceClosesFileBeforeRemoving(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source.csv")
	if err := os.WriteFile(path, []byte("Alice,30\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var handle *os.File
	accepted := &ingestoptions.ExtendedIngestResponse{Response: ingestoptions.IngestResponse{OperationID: "accepted"}}
	result, err := (ingestionDefaults{}).fromFile(t.Context(), path, []FileOption{DeleteSource()},
		func(_ context.Context, _, _ string, source ingestoptions.IngestionSource, _ *ingestoptions.IngestRequestProperties) (*ingestoptions.ExtendedIngestResponse, error) {
			stream, err := source.(*ingestoptions.FileSource).Data()
			if err != nil {
				return nil, err
			}
			handle = stream.(*os.File)
			t.Cleanup(func() { _ = handle.Close() })
			return accepted, nil
		})
	if err != nil || result != accepted {
		t.Fatalf("expected accepted response, got result=%v err=%v", result, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("source file was not deleted: %v", err)
	}
	if _, err := handle.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("source file was not closed before deletion: %v", err)
	}
}

func TestDeleteSourceWindowsSharingViolation(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows sharing-violation behavior")
	}
	path := filepath.Join(t.TempDir(), "source.csv")
	if err := os.WriteFile(path, []byte("Alice,30\n"), 0600); err != nil {
		t.Fatal(err)
	}
	blocker, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Close()
	accepted := &ingestoptions.ExtendedIngestResponse{Response: ingestoptions.IngestResponse{OperationID: "accepted"}}
	result, err := (ingestionDefaults{}).fromFile(t.Context(), path, []FileOption{DeleteSource()},
		func(context.Context, string, string, ingestoptions.IngestionSource, *ingestoptions.IngestRequestProperties) (*ingestoptions.ExtendedIngestResponse, error) {
			return accepted, nil
		})
	var clientErr *ingestoptions.IngestClientError
	var pathErr *os.PathError
	if result != accepted || !errors.As(err, &clientErr) || !clientErr.IsPermanent ||
		!errors.As(err, &pathErr) || !strings.Contains(err.Error(), "do not resubmit ingestion") {
		t.Fatalf("expected accepted response and permanent cleanup error, got result=%v err=%v", result, err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("source file was not preserved after cleanup failure: %v", err)
	}
}

func TestFileMethodsResolveDestination(t *testing.T) {
	for _, mode := range []string{"queued", "streaming", "managed"} {
		t.Run(mode, func(t *testing.T) {
			var mu sync.Mutex
			var paths, formats []string
			server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/v1/rest/ingestion/configuration" {
					_, _ = io.WriteString(w, `{"ingestionSettings":{"maxBlobsPerBatch":20}}`)
					return
				}
				format := r.URL.Query().Get("streamFormat")
				if strings.Contains(r.URL.Path, "/queued/") {
					var request ingestRequest
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					format = request.Properties.Format
				}
				mu.Lock()
				paths = append(paths, r.URL.Path)
				formats = append(formats, format)
				mu.Unlock()
				_, _ = io.WriteString(w, `{"ingestionOperationId":"operation"}`)
			}))
			defer server.Close()
			options := []ClientOption{WithDefaultDatabase("defaultdb"), WithDefaultTable("defaulttable")}
			var client IngestClient
			var err error
			switch mode {
			case "queued":
				client, err = NewQueuedClient(server.URL, options...)
			case "streaming":
				client, err = NewStreamingClient(server.URL, options...)
			case "managed":
				client, err = NewManagedStreamingClient(server.URL, server.URL, options...)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			for _, opts := range [][]FileOption{
				nil,
				{Database("overridedb"), Table("overridetable"), FileFormat(CSV)},
				nil,
			} {
				if _, err := client.FromFile(t.Context(), "https://storage.example/data.json", opts...); err != nil {
					t.Fatal(err)
				}
			}
			if queued, ok := client.(*QueuedIngestClient); ok {
				blob, err := ingestoptions.NewBlobSource("https://storage.example/batch.json", JSON)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := queued.IngestBlobs(t.Context(), []*ingestoptions.BlobSource{blob}, Table("batch"), FileFormat(CSV)); err != nil {
					t.Fatal(err)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			prefix := "/v1/rest/ingest/"
			if mode == "queued" {
				prefix = "/v1/rest/ingestion/queued/"
			}
			wantPaths := []string{prefix + "defaultdb/defaulttable", prefix + "overridedb/overridetable", prefix + "defaultdb/defaulttable"}
			wantFormats := []string{"json", "csv", "json"}
			if mode == "queued" {
				wantPaths = append(wantPaths, prefix+"defaultdb/batch")
				wantFormats = append(wantFormats, "csv")
			}
			if len(paths) != len(wantPaths) {
				t.Fatalf("requests = %v, want %v", paths, wantPaths)
			}
			for i := range wantPaths {
				if paths[i] != wantPaths[i] || formats[i] != wantFormats[i] {
					t.Fatalf("request %d: path=%q format=%q", i, paths[i], formats[i])
				}
			}
		})
	}
}

func TestFromReaderOwnership(t *testing.T) {
	for _, failure := range []bool{false, true} {
		for _, ownership := range []string{"default", "leave-open", "sdk-owned"} {
			t.Run(fmt.Sprintf("%s/failure=%t", ownership, failure), func(t *testing.T) {
				server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Error(err)
					}
					if failure {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					w.WriteHeader(http.StatusOK)
				}))
				defer server.Close()
				client, err := NewStreamingClient(server.URL, WithDefaultDatabase("db"), WithDefaultTable("table"))
				if err != nil {
					t.Fatal(err)
				}
				defer client.Close()
				reader := &trackedTestStream{Reader: strings.NewReader("Alice,30\n")}
				var opts []FileOption
				if ownership != "default" {
					opts = append(opts, WithLeaveOpen(ownership == "leave-open"))
				}
				_, err = client.FromReader(t.Context(), reader, opts...)
				if (err != nil) != failure {
					t.Fatalf("failure=%t, err=%v", failure, err)
				}
				var want int32
				if ownership == "sdk-owned" {
					want = 1
				}
				if got := reader.closes.Load(); got != want {
					t.Fatalf("reader closes=%d, want %d", got, want)
				}
			})
		}
	}
}

func TestReaderEntryPointPreservesSeeking(t *testing.T) {
	reader := strings.NewReader("prefix,data")
	if _, err := reader.Seek(7, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	_, err := (ingestionDefaults{database: "db", table: "table"}).fromReader(t.Context(), reader, nil,
		func(_ context.Context, _, _ string, source ingestoptions.IngestionSource, _ *ingestoptions.IngestRequestProperties) (*ingestoptions.ExtendedIngestResponse, error) {
			local := source.(ingestoptions.LocalSource)
			stream, err := local.Data()
			if err != nil {
				return nil, err
			}
			seeker, ok := stream.(io.Seeker)
			if !ok {
				t.Fatal("io.ReadSeeker without Close lost seekability")
			}
			if position, err := seeker.Seek(0, io.SeekCurrent); err != nil || position != 7 {
				t.Fatalf("initial position=%d, err=%v", position, err)
			}
			if _, err := seeker.Seek(0, io.SeekStart); err != nil {
				return nil, err
			}
			data, err := io.ReadAll(stream)
			if err != nil || string(data) != "prefix,data" {
				t.Fatalf("rewound data=%q, err=%v", data, err)
			}
			return nil, source.Close()
		})
	if err != nil {
		t.Fatal(err)
	}
}

func TestFileOptionsBlobMetadataAndProperties(t *testing.T) {
	id := uuid.New()
	props := &ingestoptions.IngestRequestProperties{Format: JSON, Tags: []string{"tag"}}
	_, err := (ingestionDefaults{database: "db", table: "table"}).fromFile(t.Context(),
		"https://storage.example/input.json.gz?sig=example",
		[]FileOption{RequestProperties(props), IngestionMapping([]ingestoptions.ColumnMapping{
			{Name: "Name", DataType: "string", Properties: map[string]string{"Ordinal": "0"}},
		}, CSV), RawDataSize(123), WithSourceID(id)},
		func(_ context.Context, database, table string, source ingestoptions.IngestionSource, effective *ingestoptions.IngestRequestProperties) (*ingestoptions.ExtendedIngestResponse, error) {
			blob := source.(*ingestoptions.BlobSource)
			if database != "db" || table != "table" || blob.BlobExactSize != 123 ||
				blob.SourceID() != id || blob.CompressionType() != ingestoptions.CompressionGZip {
				t.Fatalf("blob metadata lost: %+v", blob)
			}
			if effective.Format != CSV || props.Format != JSON || len(effective.Tags) != 1 ||
				len(effective.IngestionMapping) != 1 || effective.IngestionMapping[0].Name != "Name" {
				t.Fatalf("option precedence or caller properties changed: effective=%+v original=%+v", effective, props)
			}
			return nil, nil
		})
	if err != nil {
		t.Fatal(err)
	}
}

func TestFromFileExplicitNoneOverridesCompressionSuffix(t *testing.T) {
	payload := []byte("name,age\nAlice,30\n")
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		for _, suffix := range []string{".gz", ".zip"} {
			for _, dontCompress := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/dont-compress=%t", method, suffix, dontCompress), func(t *testing.T) {
					path := filepath.Join(t.TempDir(), "data.csv"+suffix)
					if err := os.WriteFile(path, payload, 0600); err != nil {
						t.Fatal(err)
					}
					cluster := newMockIngestServices(t, method)
					client := cluster.newClient(false)
					options := []FileOption{Database("db"), Table("table"), CompressionType(ingestoptions.CompressionNone)}
					if dontCompress {
						options = append(options, DontCompress())
					}
					result, err := client.FromFile(t.Context(), path, options...)
					if err != nil || result == nil || result.Kind != ingestoptions.IngestKindQueued {
						t.Fatalf("ingest local file: result=%v err=%v", result, err)
					}
					cluster.mu.Lock()
					defer cluster.mu.Unlock()
					if len(cluster.blobs) != 1 || len(cluster.submissions) != 1 {
						t.Fatalf("uploads=%d submissions=%d, want one of each", len(cluster.blobs), len(cluster.submissions))
					}
					if cluster.submissions[0].Properties.Format != "csv" {
						t.Fatalf("CSV format inference changed: %q", cluster.submissions[0].Properties.Format)
					}
					for name, blob := range cluster.blobs {
						data := blob.data
						wantSuffix := "_csv"
						if !dontCompress {
							wantSuffix += ".gz"
							reader, err := gzip.NewReader(bytes.NewReader(data))
							if err != nil {
								t.Fatalf("plain CSV was mislabeled as precompressed: %v", err)
							}
							data, err = io.ReadAll(reader)
							_ = reader.Close()
							if err != nil {
								t.Fatal(err)
							}
						}
						if !strings.HasSuffix(name, wantSuffix) || !bytes.Equal(data, payload) {
							t.Fatalf("incorrect upload name or encoding: name=%q want suffix=%q data=%q", name, wantSuffix, data)
						}
					}
				})
			}
		}
	}
}

func TestIfNotExistsRejectsInvalidJSON(t *testing.T) {
	client := &QueuedIngestClient{}
	for name, input := range map[string]string{
		"empty":          "",
		"plain-key":      "tag1",
		"encoded-string": `"tag1"`,
		"malformed":      `["tag1"`,
		"mixed-types":    `["tag1", 42]`,
		"null-array":     `null`,
		"null-key":       `["tag1", null]`,
		"trailing-json":  `["tag1"] ["tag2"]`,
	} {
		t.Run(name, func(t *testing.T) {
			result, err := client.FromReader(t.Context(), strings.NewReader("data"), IfNotExists(input))
			var argumentError *ingestoptions.IngestClientError
			if result != nil || !errors.As(err, &argumentError) || !argumentError.IsPermanent ||
				!strings.Contains(argumentError.Message, "IfNotExists") {
				t.Fatalf("expected permanent IfNotExists argument error, got result=%v err=%v", result, err)
			}
		})
	}
}

func TestFileEntryPointsRejectInvalidOptions(t *testing.T) {
	client := NewStreamingIngestClient(nil)
	for _, call := range []func() error{
		func() error { _, err := client.FromReader(t.Context(), nil); return err },
		func() error { _, err := client.FromReader(t.Context(), (*typedNilReadCloser)(nil)); return err },
		func() error { _, err := client.FromFile(t.Context(), ""); return err },
		func() error { _, err := client.FromFile(t.Context(), "data.csv", nil); return err },
		func() error { _, err := client.FromFile(t.Context(), "ftp://host/data.csv"); return err },
		func() error {
			_, err := client.FromFile(t.Context(), "https://storage/data.csv", RawDataSize(-1))
			return err
		},
		func() error {
			_, err := client.FromReader(t.Context(), strings.NewReader("data"), IngestionMapping("{invalid", CSV))
			return err
		},
		func() error {
			_, err := client.FromReader(t.Context(), strings.NewReader("data"), IngestionMapping(`[{"column":"Name"}]`, CSV))
			return err
		},
		func() error {
			_, err := client.FromReader(t.Context(), strings.NewReader("data"), IngestionMapping(`[{}]`, CSV))
			return err
		},
		func() error {
			_, err := client.FromReader(t.Context(), strings.NewReader("data"), IngestionMapping(`[]`, CSV))
			return err
		},
		func() error {
			_, err := client.FromReader(t.Context(), strings.NewReader("data"), IngestionMapping(`[{"columnName":"Name"}] true`, CSV))
			return err
		},
		func() error {
			_, err := client.FromReader(t.Context(), strings.NewReader("data"), Database(" "), Table("table"))
			return err
		},
		func() error {
			_, err := client.FromReader(t.Context(), strings.NewReader("data"), Database("db"), Table(" "))
			return err
		},
	} {
		err := call()
		var argumentError *ingestoptions.IngestClientError
		if !errors.As(err, &argumentError) || !argumentError.IsPermanent {
			t.Fatalf("expected permanent argument error, got %v", err)
		}
	}
}

func TestIngestBlobsRejectsSharedSourceOptions(t *testing.T) {
	client := &QueuedIngestClient{}
	for name, option := range map[string]FileOption{
		"compression":  CompressionType(ingestoptions.CompressionGZip),
		"no-compress":  DontCompress(),
		"source-id":    WithSourceID(uuid.New()),
		"size":         RawDataSize(123),
		"leave-closed": WithLeaveOpen(false),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := client.IngestBlobs(t.Context(), nil, option)
			var argumentError *ingestoptions.IngestClientError
			if !errors.As(err, &argumentError) || !argumentError.IsPermanent ||
				!strings.Contains(argumentError.Message, "must be set on each BlobSource") {
				t.Fatalf("expected per-source option error before submission, got %v", err)
			}
		})
	}
}

func TestNormalizeIngestProperties(t *testing.T) {
	cases := []struct {
		name     string
		path     string
		file     bool
		source   ingestoptions.DataFormat
		request  ingestoptions.DataFormat
		want     ingestoptions.DataFormat
		nilProps bool
	}{
		{"request-overrides-source", "data.csv", true, ingestoptions.FormatCSV, ingestoptions.FormatJSON, ingestoptions.FormatJSON, false},
		{"source-overrides-extension", "https://storage/data.csv", false, ingestoptions.FormatJSON, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, true},
		{"windows-compressed-file", `C:\data\DATA.JSON.GZ`, true, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, true},
		{"binary-file", "data.parquet", true, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatParquet, true},
		{"gzip-extension", "data.json.gzip", true, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, false},
		{"blob-url-query", "https://storage/DATA.JSON.zip?sig=token&filename=data.csv", false, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, false},
		{"blob-semicolon-auth", "https://storage/data.json;managed_identity=system", false, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, true},
		{"blob-encoded-semicolon", "https://storage/data%3B2026.json", false, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, true},
		{"blob-encoded-semicolon-auth", "https://storage/data%3b2026.json;managed_identity=system", false, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, true},
		{"blob-encoded-compressed-extension-auth", "https://storage/data%3B2026%2Ejson.gz;token=first;second", false, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, false},
		{"blob-gzip-semicolon-auth", "https://storage/DATA.JSON.GZ;managed_identity=system", false, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, false},
		{"blob-multiple-semicolons", "https://storage/data.json.zip;token=first;second", false, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, true},
		{"blob-query-preserves-semicolons", "https://storage/data;managed_identity=literal.json.gz?sig=token", false, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, true},
		{"file-preserves-semicolons", "data;managed_identity=literal.json.gz", true, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, true},
		{"unknown-extension", "https://storage/data.unknown", false, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatCSV, true},
		{"stream-source-format", "", false, ingestoptions.FormatJSON, ingestoptions.FormatUnknown, ingestoptions.FormatJSON, true},
		{"stream-default", "", false, ingestoptions.FormatUnknown, ingestoptions.FormatUnknown, ingestoptions.FormatCSV, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var source ingestoptions.IngestionSource
			switch {
			case tc.file:
				source = ingestoptions.NewFileSource(tc.path, tc.source)
			case tc.path != "":
				var err error
				source, err = ingestoptions.NewBlobSource(tc.path, tc.source)
				if err != nil {
					t.Fatal(err)
				}
			default:
				source = ingestoptions.NewStreamSource(nil, tc.source)
			}
			var props *ingestoptions.IngestRequestProperties
			if !tc.nilProps {
				props = &ingestoptions.IngestRequestProperties{
					Format: tc.request, IngestionMappingRef: "mapping",
				}
			}
			got := normalizeIngestProperties(source, props)
			if got.Format != tc.want {
				t.Fatalf("format = %q, want %q", got.Format, tc.want)
			}
			if props != nil && (got == props || props.Format != tc.request || got.IngestionMappingRef != "mapping") {
				t.Fatal("request properties were mutated or not preserved")
			}
			if source.Format() != tc.source {
				t.Fatal("source format was mutated")
			}
			if blob, ok := source.(*ingestoptions.BlobSource); ok && blob.BlobPath() != tc.path {
				t.Fatal("blob URI was mutated")
			}
		})
	}
}

func TestStreamingUsesSourceFormatWithNilProperties(t *testing.T) {
	formats := make(chan string, 1)
	server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		formats <- r.URL.Query().Get("streamFormat")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client, err := NewStreamingClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	source := ingestoptions.NewStreamSource(io.NopCloser(strings.NewReader(`{"value":1}`)), ingestoptions.FormatJSON)
	defer source.Close()
	if _, err := client.ingestSource(context.Background(), "db", "table", source, nil); err != nil {
		t.Fatal(err)
	}
	if got := <-formats; got != "json" {
		t.Fatalf("streamFormat = %q, want json", got)
	}
}

func TestQueuedBatchResolvesUnknownFormats(t *testing.T) {
	for _, tc := range []struct {
		name    string
		second  string
		request ingestoptions.DataFormat
		wantErr bool
	}{
		{"same-inferred-format", "b.json.gz", ingestoptions.FormatUnknown, false},
		{"same-inferred-authenticated-format", "b.json.gz;managed_identity=system", ingestoptions.FormatUnknown, false},
		{"different-inferred-formats", "b.csv", ingestoptions.FormatUnknown, true},
		{"explicit-request-format", "b.csv", ingestoptions.FormatJSON, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			formats := make(chan string, 1)
			server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodGet {
					_, _ = io.WriteString(w, `{"ingestionSettings":{"maxBlobsPerBatch":70}}`)
					return
				}
				var request ingestRequest
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
				}
				formats <- request.Properties.Format
				_, _ = io.WriteString(w, `{"ingestionOperationId":"operation"}`)
			}))
			defer server.Close()
			client, err := NewQueuedClient(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			t.Cleanup(client.configCache.Close)
			var sources []*ingestoptions.BlobSource
			for _, name := range []string{"a.json", tc.second} {
				source, err := ingestoptions.NewBlobSource("https://storage/"+name, ingestoptions.FormatUnknown)
				if err != nil {
					t.Fatal(err)
				}
				sources = append(sources, source)
			}
			var props *ingestoptions.IngestRequestProperties
			if tc.request != ingestoptions.FormatUnknown {
				props = &ingestoptions.IngestRequestProperties{Format: tc.request}
			}
			_, err = client.ingestBlobs(context.Background(), "db", "table", sources, props)
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), "same format") {
					t.Fatalf("expected format mismatch, got %v", err)
				}
				if len(formats) != 0 {
					t.Fatal("submitted mismatched formats")
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if got := <-formats; got != "json" {
					t.Fatalf("format = %q, want json", got)
				}
			}

		})
	}
}

func TestManagedFallbackResolvesFormatWithNilProperties(t *testing.T) {
	formats := make(chan string, 2)
	server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet:
			_, _ = io.WriteString(w, `{"ingestionSettings":{"maxBlobsPerBatch":70}}`)
		case strings.HasPrefix(r.URL.Path, "/v1/rest/ingest/"):
			formats <- r.URL.Query().Get("streamFormat")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":{"code":"ServiceUnavailable","message":"temporary streaming failure","@permanent":false}}`)
		default:
			var request ingestRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
			}
			formats <- request.Properties.Format
			_, _ = io.WriteString(w, `{"ingestionOperationId":"operation"}`)
		}
	}))
	defer server.Close()
	client, err := NewManagedStreamingClient(server.URL, server.URL,
		withManagedStreamingPolicy(policy.NewDefaultManagedStreamingPolicy(
			policy.WithPolicyRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 1)),
		)))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	t.Cleanup(client.queuedClient.configCache.Close)
	source, err := ingestoptions.NewBlobSource("https://storage/data.json.gz?sig=token", ingestoptions.FormatUnknown)
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.ingestSource(context.Background(), "db", "table", source, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Kind != ingestoptions.IngestKindQueued || len(formats) != 2 {
		t.Fatalf("expected streaming followed by queued ingestion, got %+v and %d requests", result, len(formats))
	}
	for range 2 {
		if got := <-formats; got != "json" {
			t.Errorf("format = %q, want json", got)
		}
	}
}
