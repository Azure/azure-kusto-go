// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/config"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/policy"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/testutil"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/upload"
)

type pausedUploadReader struct {
	*streamingPipeReader
	prefix *bytes.Reader
	active atomic.Int32
}

func (r *pausedUploadReader) Read(p []byte) (int, error) {
	r.active.Add(1)
	defer r.active.Add(-1)
	if r.prefix.Len() != 0 {
		return r.prefix.Read(p)
	}
	return r.streamingPipeReader.Read(p)
}

type seekablePausedUploadReader struct{ *pausedUploadReader }

func (r seekablePausedUploadReader) Seek(offset int64, whence int) (int64, error) {
	return r.prefix.Seek(offset, whence)
}

type uploadCloseFunc func() error

func (close uploadCloseFunc) Close() error { return close() }

func TestUploadShutdown(t *testing.T) {
	payload := make([]byte, int(ingestoptions.UploadBlockSizeBytes)+128*1024)
	rand.NewChaCha8([32]byte{}).Read(payload)
	for _, scenario := range []struct {
		name    string
		mode    string
		options []FileOption
	}{
		{"queued", "queued", nil},
		{"managed-queued", "managed-queued", nil},
		{"queued-dont-compress", "queued", []FileOption{DontCompress()}},
		{"queued-gzip-input", "queued", []FileOption{CompressionType(ingestoptions.CompressionGZip)}},
		{"queued-zip-input", "queued", []FileOption{CompressionType(ingestoptions.CompressionZip)}},
		{"queued-binary", "queued", []FileOption{FileFormat(ingestoptions.FormatParquet)}},
		{"managed-large-dont-compress", "managed-large", []FileOption{DontCompress()}},
		{"managed-large-gzip-input", "managed-large", []FileOption{CompressionType(ingestoptions.CompressionGZip)}},
		{"managed-large-zip-input", "managed-large", []FileOption{CompressionType(ingestoptions.CompressionZip)}},
		{"managed-large-binary", "managed-large", []FileOption{FileFormat(ingestoptions.FormatParquet)}},
		{"managed-large-gzip", "managed-large", nil},
	} {
		for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
			for _, ownership := range []string{"default", "borrowed", "owned"} {
				for _, seekable := range []bool{false, true} {
					for _, failure := range []string{"http-error", "transport-error", "upload-timeout", "idle-timeout", "close-error", "close-does-not-unblock"} {
						if seekable && (failure != "http-error" || scenario.mode == "managed-large") ||
							strings.HasPrefix(failure, "close-") && ownership != "owned" {
							continue
						}
						t.Run(fmt.Sprintf("%s/%s/%s/seekable=%t/%s", scenario.name, method, ownership, seekable, failure), func(t *testing.T) {
							synctest.Test(t, func(t *testing.T) {
								ctx, cancel := context.WithCancel(t.Context())
								defer cancel()
								pipe, writer := io.Pipe()
								defer pipe.Close()
								defer writer.Close()
								input := &pausedUploadReader{
									streamingPipeReader: &streamingPipeReader{PipeReader: pipe, started: make(chan struct{})},
									prefix:              bytes.NewReader(payload),
								}
								var reader io.Reader = input
								if seekable {
									reader = seekablePausedUploadReader{input}
								}
								if strings.HasPrefix(failure, "close-") {
									reader = struct {
										io.Reader
										io.Closer
									}{reader, uploadCloseFunc(func() error {
										if failure == "close-does-not-unblock" {
											input.closes.Add(1)
											return nil
										}
										_ = input.Close()
										return errors.New("source close failed")
									})}
								}
								transportErr := errors.New("upload transport failed")
								uploadStarted := make(chan struct{})
								var started sync.Once
								var requests atomic.Int32
								var secondDestinationRequests atomic.Int32
								options := []ClientOption{
									WithUploadMethod(method),
									WithMaxConcurrency(2),
									WithTokenProvider(func(context.Context) (string, error) { return "token", nil }),
									WithHTTPClient(&http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
										if r.URL.Path == "/v1/rest/ingestion/configuration" {
											return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Request: r,
												Body: io.NopCloser(strings.NewReader(`{"containerSettings":{
													"containers":[{"path":"https://account.blob.core.windows.net/first?sig=test"},{"path":"https://account.blob.core.windows.net/second?sig=test"}],
													"lakeFolders":[{"path":"https://account.dfs.core.windows.net/first?sig=test"},{"path":"https://account.dfs.core.windows.net/second?sig=test"}]
												}}`))}, nil
										}
										if r.Method == http.MethodPut && r.URL.Query().Get("resource") == "file" {
											return &http.Response{StatusCode: http.StatusCreated, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
										}
										requests.Add(1)
										if strings.HasPrefix(r.URL.Path, "/second/") {
											secondDestinationRequests.Add(1)
										}
										<-input.started
										started.Do(func() { close(uploadStarted) })
										if failure == "upload-timeout" {
											<-r.Context().Done()
											return nil, r.Context().Err()
										}
										if failure == "transport-error" {
											return nil, transportErr
										}
										if failure == "idle-timeout" {
											status := http.StatusCreated
											if method == ingestoptions.UploadMethodLake {
												status = http.StatusAccepted
											}
											return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
										}
										return &http.Response{StatusCode: http.StatusForbidden, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
									})}),
								}
								var client IngestClient
								var err error
								if scenario.mode == "queued" {
									client, err = NewQueuedClient("https://localhost", options...)
								} else {
									if scenario.mode == "managed-queued" {
										options = append(options, withManagedStreamingPolicy(forceQueuedStreamingPolicy{policy.NewDefaultManagedStreamingPolicy()}))
									}
									client, err = NewManagedStreamingClient("https://localhost", "https://localhost", options...)
								}
								if err != nil {
									t.Fatal(err)
								}
								defer client.Close()
								var logs bytes.Buffer
								logger := slog.New(slog.NewTextHandler(&logs, nil))
								switch c := client.(type) {
								case *QueuedIngestClient:
									c.logger = logger
								case *ManagedStreamingIngestClient:
									c.logger, c.queuedClient.logger = logger, logger
								}
								fileOptions := append([]FileOption{Database("db"), Table("table")}, scenario.options...)
								if ownership != "default" {
									fileOptions = append(fileOptions, WithLeaveOpen(ownership == "borrowed"))
								}
								done := make(chan error, 1)
								go func() {
									result, err := client.FromReader(ctx, reader, fileOptions...)
									if result != nil {
										t.Error("failed upload returned an ingestion result")
									}
									done <- err
								}()
								<-uploadStarted
								if strings.HasSuffix(failure, "timeout") {
									time.Sleep(ingestoptions.BlobUploadTimeout)
								} else if failure == "transport-error" {
									time.Sleep(time.Minute)
								}
								synctest.Wait()
								var gotErr error
								if failure == "close-does-not-unblock" {
									select {
									case <-done:
										t.Fatal("abandoned the upload while its input was still being read")
									default:
									}
									if input.closes.Load() != 1 {
										t.Error("did not attempt to unblock owned input")
									}
									writer.Close()
									gotErr = <-done
								} else if ownership == "owned" {
									select {
									case gotErr = <-done:
									default:
										t.Error("failed upload did not unblock its owned input")
										writer.Close()
										gotErr = <-done
									}
								} else {
									select {
									case <-done:
										t.Fatal("returned while borrowed input was still being read")
									default:
									}
									if input.closes.Load() != 0 {
										t.Error("failed upload closed caller-owned input")
									}
									writer.Close()
									gotErr = <-done
									var p [1]byte
									if _, err := pipe.Read(p[:]); err != io.EOF {
										t.Errorf("borrowed input did not remain open: %v", err)
									}
								}
								if ctx.Err() != nil {
									t.Fatal("upload failure canceled the caller's context")
								}
								if strings.HasSuffix(failure, "timeout") {
									if !errors.Is(gotErr, context.DeadlineExceeded) {
										t.Errorf("upload timeout was lost: %v", gotErr)
									}
								} else if failure == "transport-error" {
									if !errors.Is(gotErr, transportErr) {
										t.Errorf("original transport failure was lost: %v", gotErr)
									}
								} else {
									var responseErr *azcore.ResponseError
									if !errors.As(gotErr, &responseErr) || responseErr.StatusCode != http.StatusForbidden {
										t.Errorf("original upload failure was lost: %v", gotErr)
									}
								}
								if failure == "close-error" && strings.Count(logs.String(), "failed to close ingestion source") != 1 {
									t.Errorf("close failure was not logged exactly once: %s", logs.String())
								}
								var wantCloses int32
								wantSecondDestination := false
								if ownership == "owned" {
									wantCloses = 1
								} else if seekable {
									wantSecondDestination = true
								}
								if input.closes.Load() != wantCloses || (secondDestinationRequests.Load() != 0) != wantSecondDestination || requests.Load() == 0 || input.active.Load() != 0 {
									t.Errorf("unsafe upload shutdown: closes=%d want=%d second destination requests=%d want retry=%t requests=%d active reads=%d",
										input.closes.Load(), wantCloses, secondDestinationRequests.Load(), wantSecondDestination, requests.Load(), input.active.Load())
								}
							})
						})
					}
				}
			}
		}
	}
}

func newReaderCancellationClient(t *testing.T, mode string, method ingestoptions.UploadMethod, requests *atomic.Int32) IngestClient {
	t.Helper()
	options := []ClientOption{
		WithUploadMethod(method),
		WithTokenProvider(func(context.Context) (string, error) { return "token", nil }),
		WithHTTPClient(&http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
			if err := r.Context().Err(); err != nil {
				return nil, err
			}
			if r.Method == http.MethodGet && r.URL.Path == "/v1/rest/ingestion/configuration" {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Request: r,
					Body: io.NopCloser(strings.NewReader(`{"containerSettings":{
						"containers":[{"path":"https://account.blob.core.windows.net/container?sig=test"}],
						"lakeFolders":[{"path":"https://account.dfs.core.windows.net/workspace/lakehouse/Files/Ingestions?sig=test"}]
					}}`))}, nil
			}
			requests.Add(1)
			return nil, errors.New("unexpected upload or ingestion request")
		})}),
	}
	var client IngestClient
	var err error
	if mode == "queued" {
		client, err = NewQueuedClient("https://localhost", options...)
	} else {
		if mode == "managed-queued" {
			options = append(options, withManagedStreamingPolicy(forceQueuedStreamingPolicy{policy.NewDefaultManagedStreamingPolicy()}))
		}
		client, err = NewManagedStreamingClient("https://localhost", "https://localhost", options...)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return client
}

func TestFromReaderBlockedInitialReadCancellation(t *testing.T) {
	for _, mode := range []string{"queued", "managed", "managed-queued"} {
		for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
			for _, compress := range []bool{false, true} {
				for _, ownership := range []string{"default", "borrowed", "owned"} {
					for _, deadline := range []bool{false, true} {
						t.Run(fmt.Sprintf("%s/%s/gzip=%t/%s/deadline=%t", mode, method, compress, ownership, deadline), func(t *testing.T) {
							synctest.Test(t, func(t *testing.T) {
								ctx, cancel := context.WithCancel(t.Context())
								if deadline {
									cancel()
									ctx, cancel = context.WithTimeout(t.Context(), time.Second)
								}
								defer cancel()
								pipe, writer := io.Pipe()
								defer pipe.Close()
								defer writer.Close()
								input := &streamingPipeReader{PipeReader: pipe, started: make(chan struct{})}
								var requests atomic.Int32
								client := newReaderCancellationClient(t, mode, method, &requests)
								options := []FileOption{Database("db"), Table("table")}
								if !compress {
									options = append(options, DontCompress())
								}
								if ownership != "default" {
									options = append(options, WithLeaveOpen(ownership == "borrowed"))
								}
								done := make(chan error, 1)
								go func() {
									result, err := client.FromReader(ctx, input, options...)
									if result != nil {
										t.Error("canceled ingestion returned a result")
									}
									done <- err
								}()
								<-input.started
								synctest.Wait()
								if deadline {
									time.Sleep(time.Second)
								} else {
									cancel()
								}
								synctest.Wait()
								var err error
								if ownership == "owned" {
									select {
									case err = <-done:
									default:
										t.Error("cancellation did not close the owned input to release its initial read")
										// Release the old implementation without leaking its blocked read.
										pipe.Close()
										err = <-done
									}
									if got := input.closes.Load(); got != 1 {
										t.Errorf("owned reader closes=%d, want 1", got)
									}
								} else {
									select {
									case <-done:
										t.Fatal("returned ownership while borrowed input was still being read")
									default:
									}
									if input.closes.Load() != 0 {
										t.Error("SDK closed borrowed input")
									}
									if _, err := writer.Write([]byte("Alice,30\n")); err != nil {
										t.Fatal(err)
									}
									if err := writer.Close(); err != nil {
										t.Fatal(err)
									}
									err = <-done
									var p [1]byte
									if _, err := pipe.Read(p[:]); err != io.EOF {
										t.Errorf("borrowed input did not remain open: %v", err)
									}
								}
								if !errors.Is(err, ctx.Err()) {
									t.Errorf("cancellation error=%v, want %v", err, ctx.Err())
								}
								if requests.Load() != 0 {
									t.Error("canceled initial read attempted an upload or ingestion request")
								}
							})
						})
					}
				}
			}
		}
	}
}

func TestFromReaderCancellationWaitsForActiveRead(t *testing.T) {
	for _, mode := range []string{"queued", "managed", "managed-queued"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				blocked := &blockedStreamingReader{started: make(chan struct{}), release: make(chan struct{})}
				input := &trackedTestStream{Reader: io.MultiReader(blocked)}
				var requests atomic.Int32
				client := newReaderCancellationClient(t, mode, ingestoptions.UploadMethodStorage, &requests)
				done := make(chan error, 1)
				go func() {
					_, err := client.FromReader(ctx, input, Database("db"), Table("table"), WithLeaveOpen(false))
					done <- err
				}()
				<-blocked.started
				cancel()
				synctest.Wait()
				// This reader's Close does not unblock Read; cancellation must still close it,
				// but must not return ownership until the caller releases the active read.
				if input.closes.Load() != 1 {
					t.Error("cancellation did not close owned input")
				}
				var earlyErr error
				var returned bool
				select {
				case earlyErr = <-done:
					returned = true
					t.Error("returned while the source was still being read")
				default:
				}
				close(blocked.release)
				if !returned {
					earlyErr = <-done
				}
				if !errors.Is(earlyErr, context.Canceled) {
					t.Errorf("cancellation error=%v", earlyErr)
				}
				if input.closes.Load() != 1 {
					t.Error("owned input was closed more than once")
				}
			})
		})
	}
}

type blockingClosePipeReader struct {
	*streamingPipeReader
	closeStarted chan struct{}
	releaseClose chan struct{}
}

func (r *blockingClosePipeReader) Close() error {
	_ = r.streamingPipeReader.Close()
	close(r.closeStarted)
	<-r.releaseClose
	return errors.New("source close failed")
}

func TestFromReaderCancellationWaitsForClose(t *testing.T) {
	for _, mode := range []string{"queued", "managed", "managed-queued"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				pipe, writer := io.Pipe()
				defer pipe.Close()
				defer writer.Close()
				input := &blockingClosePipeReader{
					streamingPipeReader: &streamingPipeReader{PipeReader: pipe, started: make(chan struct{})},
					closeStarted:        make(chan struct{}),
					releaseClose:        make(chan struct{}),
				}
				var requests atomic.Int32
				client := newReaderCancellationClient(t, mode, ingestoptions.UploadMethodStorage, &requests)
				var logs bytes.Buffer
				logger := slog.New(slog.NewTextHandler(&logs, nil))
				switch c := client.(type) {
				case *QueuedIngestClient:
					c.logger = logger
				case *ManagedStreamingIngestClient:
					c.logger, c.queuedClient.logger = logger, logger
				}
				done := make(chan error, 1)
				go func() {
					_, err := client.FromReader(ctx, input, Database("db"), Table("table"), WithLeaveOpen(false))
					done <- err
				}()
				<-input.started
				cancel()
				// Let source cleanup race the cancellation callback without waiting on
				// sync.Once's mutex, which synctest does not consider durably blocked.
				pipe.Close()
				<-input.closeStarted
				var gotErr error
				var returned bool
				select {
				case gotErr = <-done:
					returned = true
					t.Error("returned before input Close finished")
				default:
				}
				close(input.releaseClose)
				if !returned {
					gotErr = <-done
				}
				if !errors.Is(gotErr, context.Canceled) {
					t.Errorf("cancellation error=%v", gotErr)
				}
				if input.closes.Load() != 1 {
					t.Error("input was closed more than once")
				}
				if strings.Count(logs.String(), "failed to close ingestion source") != 1 {
					t.Errorf("close failure was not logged exactly once: %s", logs.String())
				}
			})
		})
	}
}

func TestOwnedReaderEntryPointPreservesSeeking(t *testing.T) {
	for _, hasCloser := range []bool{false, true} {
		t.Run(fmt.Sprintf("closer=%t", hasCloser), func(t *testing.T) {
			original := strings.NewReader("prefix,data")
			if _, err := original.Seek(7, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			var input io.Reader = original
			if hasCloser {
				input = readSeekCloser{original}
			}
			_, err := (ingestionDefaults{}).fromReader(t.Context(), input, []FileOption{WithLeaveOpen(false)},
				func(_ context.Context, _, _ string, source ingestoptions.IngestionSource, _ *ingestoptions.IngestRequestProperties) (*ingestoptions.ExtendedIngestResponse, error) {
					defer source.Close()
					stream, err := source.(ingestoptions.LocalSource).Data()
					if err != nil {
						return nil, err
					}
					seeker, ok := stream.(io.Seeker)
					if !ok {
						t.Fatal("cancellation wrapper lost seekability")
					}
					if position, err := seeker.Seek(0, io.SeekCurrent); err != nil || position != 7 {
						t.Fatalf("initial position=%d, err=%v", position, err)
					}
					for range 2 {
						if _, err := seeker.Seek(0, io.SeekStart); err != nil {
							return nil, err
						}
						data, err := io.ReadAll(stream)
						if err != nil || string(data) != "prefix,data" {
							t.Fatalf("rewound data=%q, err=%v", data, err)
						}
					}
					return nil, nil
				})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestStreamingSourceOwnership(t *testing.T) {
	for _, fail := range []bool{false, true} {
		for _, kind := range []string{"file", "stream", "leave-open-stream"} {
			t.Run(fmt.Sprintf("%s/fail=%t", kind, fail), func(t *testing.T) {
				payload := []byte("name,age\nAlice,30\n")
				server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					reader, err := gzip.NewReader(r.Body)
					if err != nil {
						t.Error(err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					defer reader.Close()
					data, err := io.ReadAll(reader)
					if err != nil || !bytes.Equal(data, payload) {
						t.Errorf("streaming payload changed: data=%q err=%v", data, err)
					}
					if fail {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					w.WriteHeader(http.StatusOK)
				}))
				defer server.Close()
				client, err := NewStreamingClient(server.URL)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = client.Close() })
				var source ingestoptions.LocalSource
				var input *trackedTestStream
				if kind == "file" {
					source = newTestLocalSource(t, true, payload, false)
				} else {
					input = &trackedTestStream{Reader: bytes.NewReader(payload)}
					source = ingestoptions.NewStreamSource(input, ingestoptions.FormatCSV,
						ingestoptions.WithLeaveOpen(kind == "leave-open-stream"))
					t.Cleanup(func() { _ = input.Close() })
				}
				attempts := 1
				if kind == "file" && !fail {
					attempts = 2
				}
				for range attempts {
					stream, err := source.Data()
					if err != nil {
						t.Fatal(err)
					}
					result, err := client.ingestSource(context.Background(), "db", "table", source, nil)
					if fail {
						if err == nil || result != nil {
							t.Fatalf("expected streaming failure, got result=%v err=%v", result, err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
					if handle, ok := stream.(*os.File); ok {
						var b [1]byte
						if _, err := handle.Read(b[:]); !errors.Is(err, os.ErrClosed) {
							t.Fatalf("file was not closed after ingestion: %v", err)
						}
					} else {
						var wantCloses int32
						if kind == "stream" {
							wantCloses = 1
						}
						if input.closes.Load() != wantCloses {
							t.Fatalf("stream closes after ingestion=%d, want %d", input.closes.Load(), wantCloses)
						}
						if err := source.Close(); err != nil {
							t.Fatal(err)
						}
						if input.closes.Load() != wantCloses {
							t.Fatalf("stream closes=%d, want %d", input.closes.Load(), wantCloses)
						}
					}
				}
			})
		}
	}
}

func TestManagedStreamingSourceOwnership(t *testing.T) {
	for _, tc := range []struct {
		name        string
		streaming   bool
		queued      bool
		large       bool
		readFailure bool
		fail        bool
		status      int
		failures    int
	}{
		{name: "streaming-success", streaming: true, status: http.StatusOK},
		{name: "retry-success", streaming: true, status: http.StatusOK, failures: 1},
		{name: "permanent-streaming-failure", streaming: true, status: http.StatusForbidden, fail: true},
		{name: "fallback", streaming: true},
		{name: "fallback-failure", streaming: true, fail: true},
		{name: "queued-policy", queued: true},
		{name: "large-queued", large: true},
		{name: "read-failure", readFailure: true, fail: true},
	} {
		for _, leaveOpen := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/leave-open=%t", tc.name, leaveOpen), func(t *testing.T) {
				cluster := newMockIngestServices(t, ingestoptions.UploadMethodStorage)
				cluster.rejectUploads = tc.fail
				cluster.streamingStatus, cluster.streamingFailures = tc.status, tc.failures
				payload := []byte("name,age\nAlice,30\n")
				if tc.large {
					payload = bytes.Repeat([]byte("x"), int(ingestoptions.StreamingMaxRequestBodySize)+512)
				}
				var reader io.Reader = bytes.NewReader(payload)
				if tc.readFailure {
					reader = iotest.ErrReader(errors.New("source read failed"))
				}
				input := &trackedTestStream{Reader: reader}
				t.Cleanup(func() { _ = input.Close() })
				opts := []FileOption{Database("db"), Table("table"), FileFormat(ingestoptions.FormatCSV), WithLeaveOpen(leaveOpen)}
				if tc.large {
					opts = append(opts, DontCompress())
				}
				httpClient := &http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
					if r.Method != http.MethodGet && input.closes.Load() != 0 {
						t.Errorf("reader closed before %s %s completed", r.Method, r.URL.Path)
					}
					return cluster.dm.Client().Transport.RoundTrip(r)
				})}
				client := cluster.newClient(true, WithHTTPClient(httpClient)).(*ManagedStreamingIngestClient)
				client.policy = policy.NewDefaultManagedStreamingPolicy(
					policy.WithPolicyRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 2)))
				if tc.queued {
					client.policy = forceQueuedStreamingPolicy{client.policy}
				}
				result, err := client.FromReader(context.Background(), input, append(opts,
					RequestProperties(&ingestoptions.IngestRequestProperties{
						IngestionMappingRef: "CSVMapping",
						IngestionMapping:    []ingestoptions.ColumnMapping{{Name: "name"}},
					}))...)
				if tc.fail {
					if err == nil || result != nil {
						t.Fatalf("expected ingestion failure, got result=%v err=%v", result, err)
					}
				} else {
					wantKind := ingestoptions.IngestKindQueued
					if tc.status == http.StatusOK {
						wantKind = ingestoptions.IngestKindStreaming
					}
					if err != nil || result == nil || result.Kind != wantKind {
						t.Fatalf("expected ingestion kind %v, got result=%v err=%v", wantKind, result, err)
					}
				}
				var wantCloses int32
				if !leaveOpen {
					wantCloses = 1
				}
				if input.closes.Load() != wantCloses {
					t.Fatalf("stream closes=%d, want %d", input.closes.Load(), wantCloses)
				}
				cluster.mu.Lock()
				attempts := len(cluster.streamed)
				submissions := len(cluster.submissions)
				cluster.mu.Unlock()
				wantAttempts := 0
				if tc.streaming {
					wantAttempts = 2
					if tc.status == http.StatusOK {
						wantAttempts = tc.failures + 1
					} else if tc.status == http.StatusForbidden {
						wantAttempts = 1
					}
				}
				if attempts != wantAttempts {
					t.Fatalf("streaming attempts=%d, want %d", attempts, wantAttempts)
				}
				if (tc.status != 0 || tc.readFailure) && submissions != 0 {
					t.Fatal("streaming success or permanent/read failure submitted a queued request")
				}
			})
		}
	}
}

func TestQueuedSourceOwnership(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		for _, scenario := range []string{
			"compressed-success", "uncompressed-success", "upload-failure",
			"configuration-failure", "submission-failure", "read-failure",
			"both-mappings-success", "upload-cancellation", "close-failure",
		} {
			for _, leaveOpen := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/leave-open=%t", method, scenario, leaveOpen), func(t *testing.T) {
					cluster := newMockIngestServices(t, method)
					cluster.rejectUploads = scenario == "upload-failure"
					var reader io.Reader = strings.NewReader("name,age\nAlice,30\n")
					readErr := errors.New("source read failed")
					if scenario == "read-failure" {
						reader = iotest.ErrReader(readErr)
					}
					input := &trackedTestStream{Reader: reader}
					if scenario == "close-failure" {
						input.closeErr = errors.New("source close failed")
					}
					t.Cleanup(func() { _ = input.Close() })
					opts := []ingestoptions.StreamSourceOption{ingestoptions.WithLeaveOpen(leaveOpen)}
					if scenario == "uncompressed-success" {
						opts = append(opts, ingestoptions.DontCompress())
					}
					source := ingestoptions.NewStreamSource(input, ingestoptions.FormatCSV, opts...)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					httpClient := newOwnershipHTTPClient(cluster, scenario, cancel, func(r *http.Request) {
						if input.closes.Load() != 0 {
							t.Errorf("reader closed before %s %s completed", r.Method, r.URL.Path)
						}
					})
					client := cluster.newClient(false, WithHTTPClient(httpClient)).(*QueuedIngestClient)
					var logs bytes.Buffer
					client.logger = slog.New(slog.NewTextHandler(&logs, nil))
					props := &ingestoptions.IngestRequestProperties{Format: ingestoptions.FormatJSON}
					if scenario == "both-mappings-success" {
						props.IngestionMappingRef = "mapping"
						props.IngestionMapping = []ingestoptions.ColumnMapping{{Name: "name"}}
					}
					result, err := client.ingestSource(ctx, "db", "table", source, props)
					wantFailure := scenario != "compressed-success" && scenario != "uncompressed-success" &&
						scenario != "both-mappings-success" && scenario != "close-failure"
					if wantFailure {
						if err == nil || result != nil {
							t.Fatalf("expected ingestion failure, got result=%v err=%v", result, err)
						}
					} else if err != nil || result == nil {
						t.Fatalf("expected queued success, got result=%v err=%v", result, err)
					}
					if scenario == "both-mappings-success" {
						cluster.mu.Lock()
						retained := len(cluster.submissions) == 1 &&
							cluster.submissions[0].Properties.IngestionMappingRef == props.IngestionMappingRef &&
							cluster.submissions[0].Properties.IngestionMapping != ""
						cluster.mu.Unlock()
						if !retained {
							t.Fatal("queued ingestion did not retain both mapping options")
						}
					}
					if scenario == "read-failure" && !errors.Is(err, readErr) {
						t.Fatalf("source read error was not preserved: %v", err)
					}
					if scenario == "upload-cancellation" && !errors.Is(err, context.Canceled) {
						t.Fatalf("cancellation was not preserved: %v", err)
					}
					var wantCloses int32
					if !leaveOpen {
						wantCloses = 1
					}
					if input.closes.Load() != wantCloses {
						t.Fatalf("stream closes=%d, want %d", input.closes.Load(), wantCloses)
					}
					if scenario == "close-failure" && !leaveOpen && !strings.Contains(logs.String(), "failed to close ingestion source") {
						t.Fatal("source close failure was not logged")
					}
					if err := source.Close(); err != nil {
						t.Fatal(err)
					}
					if input.closes.Load() != wantCloses {
						t.Fatal("explicit source.Close changed the close count after ingestion")
					}
				})
			}
		}
	}
}

func newOwnershipHTTPClient(cluster *mockIngestServices, scenario string, cancel context.CancelFunc, assertOpen func(*http.Request)) *http.Client {
	return &http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
		assertOpen(r)
		injectFailure := (scenario == "configuration-failure" && strings.HasSuffix(r.URL.Path, "/configuration")) ||
			(scenario == "submission-failure" && strings.Contains(r.URL.Path, "/ingestion/queued/"))
		injectCancellation := scenario == "upload-cancellation" && strings.HasPrefix(r.URL.String(), cluster.storage.URL)
		if injectFailure || injectCancellation {
			if r.Body != nil {
				_ = r.Body.Close()
			}
			if injectCancellation {
				cancel()
				return nil, context.Canceled
			}
			return &http.Response{
				StatusCode: http.StatusForbidden,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":{"code":"Rejected","message":"request rejected","@permanent":true}}`)),
				Request:    r,
			}, nil
		}
		return cluster.dm.Client().Transport.RoundTrip(r)
	})}
}

func TestQueuedFileSourceOwnership(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		for _, scenario := range []string{
			"compressed-success", "uncompressed-success", "configuration-failure",
			"upload-failure", "submission-failure", "both-mappings-success", "upload-cancellation",
		} {
			t.Run(fmt.Sprintf("%s/%s", method, scenario), func(t *testing.T) {
				cluster := newMockIngestServices(t, method)
				cluster.rejectUploads = scenario == "upload-failure"
				path := filepath.Join(t.TempDir(), "data.csv")
				if err := os.WriteFile(path, []byte("name,age\nAlice,30\n"), 0600); err != nil {
					t.Fatal(err)
				}
				var opts []ingestoptions.FileSourceOption
				if scenario == "uncompressed-success" {
					opts = append(opts, ingestoptions.DontCompress())
				}
				source := ingestoptions.NewFileSource(path, ingestoptions.FormatCSV, opts...)
				t.Cleanup(func() { _ = source.Close() })
				stream, err := source.Data()
				if err != nil {
					t.Fatal(err)
				}
				handle := stream.(*os.File)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				httpClient := newOwnershipHTTPClient(cluster, scenario, cancel, func(r *http.Request) {
					if _, err := handle.Seek(0, io.SeekCurrent); err != nil {
						t.Errorf("file closed before %s %s completed: %v", r.Method, r.URL.Path, err)
					}
				})
				client := cluster.newClient(false, WithHTTPClient(httpClient))
				props := &ingestoptions.IngestRequestProperties{Format: ingestoptions.FormatJSON}
				if scenario == "both-mappings-success" {
					props.IngestionMappingRef = "mapping"
					props.IngestionMapping = []ingestoptions.ColumnMapping{{Name: "name"}}
				}
				result, err := client.ingestSource(ctx, "db", "table", source, props)
				if scenario == "compressed-success" || scenario == "uncompressed-success" || scenario == "both-mappings-success" {
					if err != nil || result == nil {
						t.Fatalf("expected queued success, got result=%v err=%v", result, err)
					}
				} else if err == nil || result != nil {
					t.Fatalf("expected ingestion failure, got result=%v err=%v", result, err)
				}
				if scenario == "both-mappings-success" {
					cluster.mu.Lock()
					retained := len(cluster.submissions) == 1 &&
						cluster.submissions[0].Properties.IngestionMappingRef == props.IngestionMappingRef &&
						cluster.submissions[0].Properties.IngestionMapping != ""
					cluster.mu.Unlock()
					if !retained {
						t.Fatal("queued ingestion did not retain both mapping options")
					}
				}
				if scenario == "upload-cancellation" && !errors.Is(err, context.Canceled) {
					t.Fatalf("cancellation was not preserved: %v", err)
				}
				var b [1]byte
				if _, err := handle.Read(b[:]); !errors.Is(err, os.ErrClosed) {
					t.Fatalf("SDK did not close its file: %v", err)
				}
				if _, err := os.Stat(path); err != nil {
					t.Fatalf("source file was removed or made inaccessible: %v", err)
				}
				if err := source.Close(); err != nil {
					t.Fatalf("explicit close after ingestion failed: %v", err)
				}
			})
		}
	}
}

type cleanupCache struct {
	config.ConfigurationCache
	closes atomic.Int32
}

func (c *cleanupCache) Close() {
	c.closes.Add(1)
	if c.ConfigurationCache != nil {
		c.ConfigurationCache.Close()
	}
}

type cleanupUploader struct {
	upload.Uploader
	closes atomic.Int32
	err    error
}

func (u *cleanupUploader) Close() error {
	u.closes.Add(1)
	if u.Uploader != nil {
		if err := u.Uploader.Close(); err != nil {
			return errors.Join(err, u.err)
		}
	}
	return u.err
}

func TestFactoryClientCloseReleasesOwnedResources(t *testing.T) {
	for _, managed := range []bool{false, true} {
		name := "queued"
		if managed {
			name = "managed"
		}
		t.Run(name, func(t *testing.T) {
			var client sourceIngestClient
			var queued *QueuedIngestClient
			if managed {
				c, err := NewManagedStreamingClient("https://ingest-cluster.kusto.windows.net", "https://cluster.kusto.windows.net")
				if err != nil {
					t.Fatal(err)
				}
				client, queued = c, c.queuedClient
			} else {
				c, err := NewQueuedClient("https://ingest-cluster.kusto.windows.net")
				if err != nil {
					t.Fatal(err)
				}
				client, queued = c, c
			}
			t.Cleanup(func() { _ = client.Close() })
			cache := &cleanupCache{ConfigurationCache: queued.configCache}
			closeFailure := errors.New("uploader close failed")
			uploader := &cleanupUploader{Uploader: queued.uploader, err: closeFailure}
			queued.configCache, queued.uploader = cache, uploader
			var wg sync.WaitGroup
			for range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := client.Close(); !errors.Is(err, closeFailure) {
						t.Errorf("close did not retain the uploader error: %v", err)
					}
				}()
			}
			wg.Wait()
			if cache.closes.Load() != 1 || uploader.closes.Load() != 1 {
				t.Fatalf("owned resources were not closed exactly once: cache=%d, uploader=%d",
					cache.closes.Load(), uploader.closes.Load())
			}
		})
	}
}

func TestClientClosePreservesInjectedCacheOwnership(t *testing.T) {
	for _, ownsUploader := range []bool{false, true} {
		name := "caller-owned-uploader"
		if ownsUploader {
			name = "client-owned-uploader"
		}
		t.Run(name, func(t *testing.T) {
			cache := &cleanupCache{}
			uploader := &cleanupUploader{}
			client := newQueuedIngestClient(nil, cache, uploader, ownsUploader)
			for range 2 {
				if err := client.Close(); err != nil {
					t.Fatal(err)
				}
			}
			var wantUploaderCloses int32
			if ownsUploader {
				wantUploaderCloses = 1
			}
			if cache.closes.Load() != 0 || uploader.closes.Load() != wantUploaderCloses {
				t.Fatalf("client closed caller-owned resources: cache=%d, uploader=%d",
					cache.closes.Load(), uploader.closes.Load())
			}
		})
	}
}
