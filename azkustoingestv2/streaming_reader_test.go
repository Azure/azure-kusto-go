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

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

type requestDrivenReader struct {
	started *atomic.Bool
	reads   atomic.Int32
	input   io.Reader
}

type blockedStreamingReader struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
	reads   atomic.Int32
}

func (r *blockedStreamingReader) Read(p []byte) (int, error) {
	r.reads.Add(1)
	r.once.Do(func() { close(r.started) })
	<-r.release
	return copy(p, "Alice,30\n"), io.EOF
}

type streamingPipeReader struct {
	*io.PipeReader
	started chan struct{}
	once    sync.Once
	closes  atomic.Int32
}

func (r *streamingPipeReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.started) })
	return r.PipeReader.Read(p)
}

func (r *streamingPipeReader) Close() error {
	r.closes.Add(1)
	return r.PipeReader.Close()
}

func TestStreamingBlockedPipeShutdown(t *testing.T) {
	for _, format := range []ingestoptions.DataFormat{ingestoptions.FormatCSV, ingestoptions.FormatParquet} {
		for _, leaveOpen := range []bool{false, true} {
			for _, scenario := range []string{"cancellation", "deadline", "success", "service-error", "transport-error"} {
				t.Run(fmt.Sprintf("%s/%s/leave-open=%t", format, scenario, leaveOpen), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						ctx, cancel := context.WithCancel(t.Context())
						if scenario == "deadline" {
							cancel()
							ctx, cancel = context.WithTimeout(t.Context(), time.Second)
						}
						defer cancel()
						pipe, writer := io.Pipe()
						defer pipe.Close()
						defer writer.Close()
						input := &streamingPipeReader{PipeReader: pipe, started: make(chan struct{})}
						readDone := make(chan error, 1)
						transportFailure := errors.New("transport failed")
						client, err := NewStreamingClient("https://localhost",
							WithHTTPClient(&http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
								go func() {
									_, err := io.Copy(io.Discard, r.Body)
									readDone <- err
								}()
								<-input.started
								if err := r.Body.Close(); err != nil {
									return nil, err
								}
								switch scenario {
								case "cancellation", "deadline":
									<-r.Context().Done()
									return nil, r.Context().Err()
								case "transport-error":
									return nil, transportFailure
								case "service-error":
									return &http.Response{StatusCode: http.StatusRequestEntityTooLarge, Header: make(http.Header),
										Body:    io.NopCloser(strings.NewReader(`{"error":{"code":"RequestTooLarge","message":"too large","@permanent":true}}`)),
										Request: r}, nil
								default:
									return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header),
										Body: http.NoBody, Request: r}, nil
								}
							})}))
						if err != nil {
							t.Fatal(err)
						}
						defer client.Close()
						type outcome struct {
							result *ingestoptions.ExtendedIngestResponse
							err    error
						}
						done := make(chan outcome, 1)
						go func() {
							result, err := client.FromReader(ctx, input, Database("db"), Table("table"),
								FileFormat(format), WithLeaveOpen(leaveOpen))
							done <- outcome{result, err}
						}()
						<-input.started
						switch scenario {
						case "cancellation":
							cancel()
						case "deadline":
							time.Sleep(time.Second)
						}
						synctest.Wait()
						var got outcome
						if leaveOpen {
							if input.closes.Load() != 0 {
								t.Error("SDK closed the caller-owned pipe")
							}
							select {
							case <-done:
								t.Fatal("returned ownership while the borrowed pipe was still being read")
							default:
							}
							if _, err := writer.Write([]byte("Alice,30\n")); err != nil {
								t.Fatalf("caller-owned pipe is no longer writable: %v", err)
							}
							if err := writer.Close(); err != nil {
								t.Fatal(err)
							}
							got = <-done
							var p [1]byte
							if _, err := pipe.Read(p[:]); err != io.EOF {
								t.Fatalf("caller-owned pipe was closed instead of remaining usable: %v", err)
							}
						} else {
							select {
							case got = <-done:
							default:
								t.Error("SDK-owned pipe was not closed to unblock the active read")
								// Release the old implementation so the regression fails without leaking a goroutine.
								pipe.Close()
								got = <-done
							}
							if input.closes.Load() != 1 {
								t.Errorf("owned pipe closes=%d, want 1", input.closes.Load())
							}
						}
						if err := <-readDone; !errors.Is(err, io.ErrClosedPipe) {
							t.Fatalf("active HTTP read did not stop cleanly: %v", err)
						}
						switch scenario {
						case "cancellation":
							if got.result != nil || !errors.Is(got.err, context.Canceled) {
								t.Fatalf("cancellation was not preserved: result=%v err=%v", got.result, got.err)
							}
						case "deadline":
							if got.result != nil || !errors.Is(got.err, context.DeadlineExceeded) {
								t.Fatalf("deadline was not preserved: result=%v err=%v", got.result, got.err)
							}
						case "transport-error":
							if got.result != nil || !errors.Is(got.err, transportFailure) {
								t.Fatalf("transport error was not preserved: result=%v err=%v", got.result, got.err)
							}
						case "service-error":
							var serviceErr *ingestoptions.IngestRequestError
							if got.result != nil || !errors.As(got.err, &serviceErr) || serviceErr.HTTPStatusCode != http.StatusRequestEntityTooLarge {
								t.Fatalf("service error was not preserved: result=%v err=%v", got.result, got.err)
							}
						case "success":
							if got.result == nil || got.err != nil {
								t.Fatalf("early success was not preserved: result=%v err=%v", got.result, got.err)
							}
						}
					})
				})
			}
		}
	}
}

func TestStreamingWaitsForActiveHTTPRead(t *testing.T) {
	for _, format := range []ingestoptions.DataFormat{ingestoptions.FormatCSV, ingestoptions.FormatParquet} {
		for _, leaveOpen := range []bool{false, true} {
			for _, scenario := range []string{"success", "service-error", "transport-error", "cancellation"} {
				t.Run(fmt.Sprintf("%s/%s/leave-open=%t", format, scenario, leaveOpen), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						ctx, cancel := context.WithCancel(t.Context())
						defer cancel()
						input := &blockedStreamingReader{started: make(chan struct{}), release: make(chan struct{})}
						var release sync.Once
						unblock := func() { release.Do(func() { close(input.release) }) }
						defer unblock()
						stream := &trackedTestStream{Reader: input}
						transportFailure := errors.New("transport failed")
						readDone := make(chan error, 1)
						var body io.ReadCloser
						client, err := NewStreamingClient("https://localhost",
							WithHTTPClient(&http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
								body = r.Body
								go func() {
									var p [1]byte
									_, err := body.Read(p[:])
									readDone <- err
								}()
								<-input.started
								// The transport must be able to close the body without waiting for source input.
								if err := body.Close(); err != nil {
									return nil, err
								}
								switch scenario {
								case "transport-error":
									return nil, transportFailure
								case "cancellation":
									cancel()
									return nil, ctx.Err()
								}
								status, response := http.StatusOK, "{}"
								if scenario == "service-error" {
									status = http.StatusRequestEntityTooLarge
									response = `{"error":{"code":"RequestTooLarge","message":"too large","@permanent":true}}`
								}
								return &http.Response{StatusCode: status, Header: make(http.Header),
									Body: io.NopCloser(strings.NewReader(response)), Request: r}, nil
							})}))
						if err != nil {
							t.Fatal(err)
						}
						defer client.Close()
						source := ingestoptions.NewStreamSource(stream, format, ingestoptions.WithLeaveOpen(leaveOpen))
						type outcome struct {
							result *ingestoptions.ExtendedIngestResponse
							err    error
						}
						done := make(chan outcome, 1)
						go func() {
							result, err := client.ingestSource(ctx, "db", "table", source, nil)
							done <- outcome{result, err}
						}()
						<-input.started
						synctest.Wait()
						select {
						case <-done:
							t.Fatal("ingestion returned while HTTP was still reading the source")
						default:
						}
						var wantCloses int32
						if !leaveOpen {
							wantCloses = 1
						}
						if stream.closes.Load() != wantCloses {
							t.Fatalf("source closes before waiting=%d, want %d", stream.closes.Load(), wantCloses)
						}
						unblock()
						got := <-done
						<-readDone
						switch scenario {
						case "success":
							if got.err != nil || got.result == nil {
								t.Fatalf("expected success, got result=%v err=%v", got.result, got.err)
							}
						case "service-error":
							var serviceErr *ingestoptions.IngestRequestError
							if got.result != nil || !errors.As(got.err, &serviceErr) || serviceErr.HTTPStatusCode != http.StatusRequestEntityTooLarge {
								t.Fatalf("early service rejection was not preserved: %v", got.err)
							}
						case "transport-error":
							if got.result != nil || !errors.Is(got.err, transportFailure) {
								t.Fatalf("transport failure was not preserved: %v", got.err)
							}
						case "cancellation":
							if got.result != nil || !errors.Is(got.err, context.Canceled) {
								t.Fatalf("cancellation was not preserved: %v", got.err)
							}
						}
						if stream.closes.Load() != wantCloses {
							t.Fatalf("source closes=%d, want %d", stream.closes.Load(), wantCloses)
						}
						var p [1]byte
						if _, err := body.Read(p[:]); !errors.Is(err, io.ErrClosedPipe) {
							t.Fatalf("expected closed request body, got %v", err)
						}
						if input.reads.Load() != 1 {
							t.Fatalf("source was read after shutdown: reads=%d", input.reads.Load())
						}
					})
				})
			}
		}
	}
}

func TestStreamingConcurrentShutdown(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		t.Run(fmt.Sprintf("gzip=%t", compressed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				input := &blockedStreamingReader{started: make(chan struct{}), release: make(chan struct{})}
				var release sync.Once
				unblock := func() { release.Do(func() { close(input.release) }) }
				defer unblock()
				var body streamingRequestBody = &streamingSourceReader{source: input}
				if compressed {
					body = newStreamingGzipReader(input)
				}
				readDone := make(chan error, 1)
				go func() {
					var p [1]byte
					_, err := body.Read(p[:])
					readDone <- err
				}()
				<-input.started
				if err := body.Close(); err != nil {
					t.Fatal(err)
				}
				const closers = 32
				stopped := make(chan struct{}, closers)
				rejectedReads := make(chan error, closers)
				for range closers {
					go func() {
						body.closeAndWait()
						stopped <- struct{}{}
					}()
					go func() {
						var p [1]byte
						_, err := body.Read(p[:])
						rejectedReads <- err
					}()
				}
				synctest.Wait()
				select {
				case <-stopped:
					t.Fatal("shutdown finished while a source read was active")
				default:
				}
				for range closers {
					if err := <-rejectedReads; !errors.Is(err, io.ErrClosedPipe) {
						t.Fatalf("read was not rejected during shutdown: %v", err)
					}
				}
				unblock()
				if err := <-readDone; !errors.Is(err, io.ErrClosedPipe) {
					t.Fatalf("active read did not stop after shutdown: %v", err)
				}
				for range closers {
					<-stopped
				}
				if input.reads.Load() != 1 {
					t.Fatalf("source was read after shutdown: reads=%d", input.reads.Load())
				}
			})
		})
	}
}

func TestStreamingConcurrentReaderOwnership(t *testing.T) {
	type request struct {
		name       string
		payload    []byte
		reader     io.Reader
		path       string
		stream     *trackedTestStream
		file       *os.File
		sdkOwned   bool
		compressed bool
		options    []FileOption
	}
	var requests []request
	dir := t.TempDir()
	for _, encoding := range []string{"gzip", "dont-compress", "binary", "precompressed"} {
		for _, kind := range []string{"reader-only", "seekable", "caller-stream", "sdk-stream", "caller-file", "sdk-file", "file-path"} {
			req := request{name: strings.ReplaceAll(encoding+"_"+kind, "-", "_")}
			req.payload = []byte(strings.Repeat(req.name+",42\n", 512))
			req.options = []FileOption{Database("db"), Table(req.name), FileFormat(CSV)}
			req.compressed = encoding == "gzip" || encoding == "precompressed"
			wire := req.payload
			switch encoding {
			case "dont-compress":
				req.options = append(req.options, DontCompress())
			case "binary":
				req.options = append(req.options, FileFormat(Parquet))
			case "precompressed":
				var compressed bytes.Buffer
				writer := gzip.NewWriter(&compressed)
				if _, err := writer.Write(wire); err != nil {
					t.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					t.Fatal(err)
				}
				wire = compressed.Bytes()
				req.options = append(req.options, CompressionType(ingestoptions.CompressionGZip))
			}
			switch kind {
			case "reader-only":
				req.reader = struct{ io.Reader }{bytes.NewReader(wire)}
			case "seekable":
				const prefix = "skip this prefix"
				reader := bytes.NewReader(append([]byte(prefix), wire...))
				if _, err := reader.Seek(int64(len(prefix)), io.SeekStart); err != nil {
					t.Fatal(err)
				}
				req.reader = reader
			case "caller-stream", "sdk-stream":
				req.stream = &trackedTestStream{Reader: bytes.NewReader(wire)}
				req.reader = req.stream
				req.sdkOwned = kind == "sdk-stream"
				if req.sdkOwned {
					req.options = append(req.options, WithLeaveOpen(false))
				}
			case "caller-file", "sdk-file", "file-path":
				path := filepath.Join(dir, req.name+".data")
				if err := os.WriteFile(path, wire, 0600); err != nil {
					t.Fatal(err)
				}
				if kind == "file-path" {
					req.path = path
					req.options = append(req.options, DeleteSource())
				} else {
					file, err := os.Open(path)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = file.Close() })
					req.file, req.reader = file, file
					req.sdkOwned = kind == "sdk-file"
					if req.sdkOwned {
						req.options = append(req.options, WithLeaveOpen(false))
					}
				}
			}
			requests = append(requests, req)
		}
	}
	expected := make(map[string]request, len(requests))
	for _, req := range requests {
		expected[req.name] = req
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var arrivals atomic.Int32
	allStarted := make(chan struct{})
	client, err := NewStreamingClient("https://localhost",
		WithHTTPClient(&http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
			defer r.Body.Close()
			if arrivals.Add(1) == int32(len(requests)) {
				close(allStarted)
			}
			select {
			case <-allStarted:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			name := strings.TrimPrefix(r.URL.Path, "/v1/rest/ingest/db/")
			req, ok := expected[name]
			if !ok {
				return nil, fmt.Errorf("unexpected destination %q", name)
			}
			var reader io.Reader = r.Body
			if req.compressed {
				if r.Header.Get("Content-Encoding") != "gzip" {
					return nil, fmt.Errorf("%s: missing gzip header", name)
				}
				gzipReader, err := gzip.NewReader(reader)
				if err != nil {
					return nil, err
				}
				defer gzipReader.Close()
				reader = gzipReader
			} else if r.Header.Get("Content-Encoding") != "" {
				return nil, fmt.Errorf("%s: unexpected compression", name)
			}
			data, err := io.ReadAll(reader)
			if err != nil {
				return nil, err
			}
			if !bytes.Equal(data, req.payload) {
				return nil, fmt.Errorf("%s: payload corrupted or initial reader offset lost", name)
			}
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
		})}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var workers sync.WaitGroup
	for _, req := range requests {
		workers.Go(func() {
			var result *ingestoptions.ExtendedIngestResponse
			var err error
			if req.path != "" {
				result, err = client.FromFile(ctx, req.path, req.options...)
			} else {
				result, err = client.FromReader(ctx, req.reader, req.options...)
			}
			if err != nil || result == nil || result.Kind != ingestoptions.IngestKindStreaming {
				t.Errorf("%s: expected streaming success, got result=%v err=%v", req.name, result, err)
				return
			}
			if req.stream != nil {
				var wantCloses int32
				if req.sdkOwned {
					wantCloses = 1
				}
				if req.stream.closes.Load() != wantCloses {
					t.Errorf("%s: closes=%d, want %d", req.name, req.stream.closes.Load(), wantCloses)
				}
			}
			if req.file != nil {
				_, err := req.file.Seek(0, io.SeekStart)
				if req.sdkOwned && !errors.Is(err, os.ErrClosed) {
					t.Errorf("%s: SDK-owned file was not closed: %v", req.name, err)
				} else if !req.sdkOwned && err != nil {
					t.Errorf("%s: caller-owned file is no longer usable: %v", req.name, err)
				}
			}
			if req.path != "" {
				if _, err := os.Stat(req.path); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("%s: source file was not closed and deleted: %v", req.name, err)
				}
			}
		})
	}
	workers.Wait()
	t.Logf("verified %d concurrent requests sharing one client across reader types and compression modes", len(requests))
}

func (r *requestDrivenReader) Read(p []byte) (int, error) {
	r.reads.Add(1)
	if !r.started.Load() {
		return 0, errors.New("source read before HTTP request")
	}
	return r.input.Read(p)
}

func TestStreamingNilReaderReturnsError(t *testing.T) {
	client := NewStreamingIngestClient(nil)
	result, err := client.ingestSource(context.Background(), "db", "table",
		ingestoptions.NewStreamSource(nil, ingestoptions.FormatCSV), nil)
	var clientErr *ingestoptions.IngestClientError
	if result != nil || !errors.As(err, &clientErr) || !clientErr.IsPermanent {
		t.Fatalf("expected nil source data error before HTTP, got result=%v err=%v", result, err)
	}
}

func TestStreamingRequestDrivenReader(t *testing.T) {
	for _, format := range []ingestoptions.DataFormat{ingestoptions.FormatCSV, ingestoptions.FormatParquet} {
		for _, leaveOpen := range []bool{false, true} {
			for _, scenario := range []string{"success", "read-failure", "early-response", "auth-failure", "cancellation"} {
				t.Run(fmt.Sprintf("%s/%s/leave-open=%t", format, scenario, leaveOpen), func(t *testing.T) {
					payload := []byte(strings.Repeat("Alice,30\n", 10000))
					failure := errors.New("source read failed")
					payloadReader := bytes.NewReader(payload)
					var input io.Reader = payloadReader
					if scenario == "read-failure" {
						input = io.MultiReader(input, iotest.ErrReader(failure))
					}

					var started atomic.Bool
					reader := &requestDrivenReader{started: &started, input: input}
					stream := &trackedTestStream{Reader: reader}
					source := ingestoptions.NewStreamSource(stream, format, ingestoptions.WithLeaveOpen(leaveOpen))
					t.Cleanup(func() { _ = stream.Close() })
					var body io.ReadCloser
					authFailure := errors.New("authentication failed")
					client, err := NewStreamingClient("https://localhost",
						WithTokenProvider(func(context.Context) (string, error) {
							if scenario == "auth-failure" {
								return "", authFailure
							}
							return "token", nil
						}),
						WithHTTPClient(&http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
							started.Store(true)
							body = r.Body
							if scenario == "cancellation" {
								return nil, r.Context().Err()
							}
							status, response := http.StatusOK, "{}"
							if scenario == "early-response" {
								status = http.StatusRequestEntityTooLarge
								response = `{"error":{"code":"RequestTooLarge","message":"too large","@permanent":true}}`
							} else {
								var first [1]byte
								n, err := r.Body.Read(first[:])
								if err != nil {
									return nil, err
								}
								if payloadReader.Len() == 0 {
									t.Error("HTTP reader buffered the complete source before returning initial bytes")
								}
								rest, err := io.ReadAll(r.Body)
								if err != nil {
									return nil, err
								}
								data := append(first[:n:n], rest...)
								if format == ingestoptions.FormatCSV {
									if r.Header.Get("Content-Encoding") != "gzip" {
										t.Error("automatic gzip header was not set")
									}
									gzipReader, err := gzip.NewReader(bytes.NewReader(data))
									if err != nil {
										return nil, err
									}
									data, err = io.ReadAll(gzipReader)
									closeErr := gzipReader.Close()
									if err != nil || closeErr != nil {
										return nil, errors.Join(err, closeErr)
									}
								} else if r.Header.Get("Content-Encoding") != "" {
									t.Error("binary source was compressed")
								}
								if !bytes.Equal(data, payload) {
									t.Error("incremental streaming changed the payload")
								}
							}
							return &http.Response{StatusCode: status, Header: make(http.Header),
								Body: io.NopCloser(strings.NewReader(response)), Request: r}, nil
						})}))
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = client.Close() })
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					if scenario == "cancellation" {
						cancel()
					}
					result, err := client.ingestSource(ctx, "db", "table", source, nil)
					switch scenario {
					case "success":
						if err != nil || result == nil || result.Kind != ingestoptions.IngestKindStreaming {
							t.Fatalf("expected streaming success, got result=%v err=%v", result, err)
						}
					case "read-failure":
						if result != nil || !errors.Is(err, failure) {
							t.Fatalf("source read error was not preserved: result=%v err=%v", result, err)
						}
					case "auth-failure":
						if result != nil || !errors.Is(err, authFailure) || started.Load() {
							t.Fatalf("authentication failure was not preserved before transport: result=%v err=%v", result, err)
						}
					case "cancellation":
						if result != nil || !errors.Is(err, context.Canceled) {
							t.Fatalf("cancellation was not preserved: result=%v err=%v", result, err)
						}
					case "early-response":
						var serviceErr *ingestoptions.IngestRequestError
						if result != nil || !errors.As(err, &serviceErr) || serviceErr.HTTPStatusCode != http.StatusRequestEntityTooLarge {
							t.Fatalf("early service rejection was not preserved: result=%v err=%v", result, err)
						}
					}
					if scenario == "early-response" || scenario == "auth-failure" || scenario == "cancellation" {
						if reader.reads.Load() != 0 {
							t.Fatalf("source was read %d times without HTTP consuming the body", reader.reads.Load())
						}
					}
					wantCloses := int32(1)
					if leaveOpen {
						wantCloses = 0
					}
					if stream.closes.Load() != wantCloses {
						t.Fatalf("source closes=%d, want %d", stream.closes.Load(), wantCloses)
					}
					if body != nil {
						var p [1]byte
						if _, err := body.Read(p[:]); !errors.Is(err, io.ErrClosedPipe) {
							t.Fatalf("request reader was not closed on return: %v", err)
						}
					}
				})
			}
		}
	}
}
