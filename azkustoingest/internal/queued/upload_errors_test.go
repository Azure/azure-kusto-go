package queued

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingest/internal/properties"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
)

// failingSource is a seekable source whose reads return data and then an error.
type failingSource struct{ err error }

func (f failingSource) Read(p []byte) (int, error)     { return copy(p, "a,b,c\n"), f.err }
func (f failingSource) Seek(int64, int) (int64, error) { return 0, nil }

// countedSource counts how many times the source is rewound.
type countedSource struct {
	failingSource
	rewinds int
}

func (c *countedSource) Seek(_ int64, whence int) (int64, error) {
	if whence == io.SeekStart {
		c.rewinds++
	}
	return 0, nil
}

// reportingManager records the results reported for the storage containers.
type reportingManager struct {
	*fakeResourceManager
	results []bool
}

func (m *reportingManager) ReportStorageResourceResult(_ string, success bool) {
	m.results = append(m.results, success)
}

// Inside a synctest bubble a producer left blocked on its pipe fails the test.
func TestUploadErrorsKeepCauseAndReleaseProducers(t *testing.T) {
	t.Parallel()

	errSource := errors.New("source read failed")
	errUpload := errors.New("upload failed")
	containers := []string{
		"https://account.blob.core.windows.net/container",
		"https://account.blob.core.windows.net/container2",
		"https://account.blob.core.windows.net/container3",
		"https://account.blob.core.windows.net/container4",
	}
	readAll := func(_ context.Context, r io.Reader, _ *azblob.Client, _ string, _ string, _ *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
		_, err := io.Copy(io.Discard, r)
		return azblob.UploadStreamResponse{}, err
	}
	failUnread := func(context.Context, io.Reader, *azblob.Client, string, string, *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
		return azblob.UploadStreamResponse{}, errUpload
	}

	props := properties.All{Ingestion: properties.Ingestion{Additional: properties.Additional{Format: properties.CSV}}}

	for _, count := range []int{1, 3, 4} {
		for name, tc := range map[string]struct {
			upload    uploadStream
			sourceErr error
			want      error
			attempts  int
		}{
			"source error": {readAll, errSource, errSource, 1},
			// The source is healthy, so every attempt allowed by the retry policy is used.
			"upload unread": {failUnread, io.EOF, errUpload, min(count, StorageMaxRetryPolicy)},
		} {
			newIngestion := func(attempts *int) *Ingestion {
				return &Ingestion{
					uploadStream: func(ctx context.Context, r io.Reader, client *azblob.Client, container, blob string, o *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
						*attempts++
						return tc.upload(ctx, r, client, container, blob, o)
					},
					mgr: newFakeResourceManager(containers[:count], []string{"https://account.queue.core.windows.net/queue"}, nil),
				}
			}

			t.Run(name+" from reader "+string(rune('0'+count)), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					attempts := 0
					src := &countedSource{failingSource: failingSource{tc.sourceErr}}
					_, _, err := newIngestion(&attempts).UploadReaderToBlob(t.Context(), src, props)
					if !errors.Is(err, tc.want) {
						t.Fatalf("got err == %v, want it to wrap %v", err, tc.want)
					}
					if attempts != tc.attempts {
						t.Fatalf("got %d upload attempts, want %d", attempts, tc.attempts)
					}
					if src.rewinds != tc.attempts-1 {
						t.Fatalf("got %d rewinds, want one before each retry (%d)", src.rewinds, tc.attempts-1)
					}
				})
			})

			if tc.want != errUpload {
				continue
			}
			t.Run(name+" from file "+string(rune('0'+count)), func(t *testing.T) {
				from := filepath.Join(t.TempDir(), "data.csv")
				if err := os.WriteFile(from, []byte("a,b,c\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				synctest.Test(t, func(t *testing.T) {
					attempts := 0
					_, _, err := newIngestion(&attempts).UploadLocalToBlob(t.Context(), from, props)
					if !errors.Is(err, tc.want) {
						t.Fatalf("got err == %v, want it to wrap %v", err, tc.want)
					}
					if attempts != tc.attempts {
						t.Fatalf("got %d upload attempts, want %d", attempts, tc.attempts)
					}
				})
			})
		}
	}
}

// slowSource blocks in its first Read until released, and records whether it was rewound during that read.
type slowSource struct {
	once                sync.Once
	started             chan struct{}
	release             chan struct{}
	reading, seekDuring atomic.Bool
	seeks               atomic.Int32
}

func (s *slowSource) Read([]byte) (int, error) {
	s.reading.Store(true)
	defer s.reading.Store(false)
	s.once.Do(func() { close(s.started) })
	<-s.release
	return 0, io.EOF
}

func (s *slowSource) Seek(_ int64, whence int) (int64, error) {
	if whence == io.SeekCurrent {
		return 0, nil // only checks that the source is seekable
	}
	s.seekDuring.Store(s.reading.Load())
	s.seeks.Add(1)
	return 0, nil
}

func TestUploadReaderToBlobWaitsForProducerBeforeRewind(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		calls := 0
		src := &slowSource{release: make(chan struct{}), started: make(chan struct{})}
		ing := &Ingestion{
			mgr: newFakeResourceManager([]string{
				"https://account.blob.core.windows.net/container",
				"https://account.blob.core.windows.net/container2",
			}, []string{"https://account.queue.core.windows.net/queue"}, nil),
			uploadStream: func(_ context.Context, r io.Reader, _ *azblob.Client, _ string, _ string, _ *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
				calls++
				if calls == 1 {
					<-src.started // fail only once the producer is blocked in the source's Read
					return azblob.UploadStreamResponse{}, errors.New("upload failed")
				}
				_, err := io.Copy(io.Discard, r)
				return azblob.UploadStreamResponse{}, err
			},
		}

		done := make(chan error, 1)
		go func() {
			_, _, err := ing.UploadReaderToBlob(t.Context(), src, properties.All{Ingestion: properties.Ingestion{Additional: properties.Additional{Format: properties.CSV}}})
			done <- err
		}()

		synctest.Wait()
		if src.seeks.Load() != 0 {
			t.Error("source was rewound while the previous producer was still reading it")
		}
		close(src.release)
		if err := <-done; err != nil {
			t.Fatalf("got err == %v, want the retry to succeed", err)
		}
		if src.seekDuring.Load() {
			t.Error("Seek ran concurrently with Read")
		}
	})
}

func TestSourceErrorsAreNotRetried(t *testing.T) {
	t.Parallel()

	for name, dontCompress := range map[string]bool{"compressed": false, "uncompressed": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				errSource := errors.New("source read failed")
				calls := 0
				mgr := &reportingManager{fakeResourceManager: newFakeResourceManager([]string{
					"https://account.blob.core.windows.net/container",
					"https://account.blob.core.windows.net/container2",
					"https://account.blob.core.windows.net/container3",
				}, []string{"https://account.queue.core.windows.net/queue"}, nil)}
				ing := &Ingestion{
					mgr: mgr,
					uploadStream: func(_ context.Context, r io.Reader, _ *azblob.Client, _ string, _ string, _ *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
						calls++
						_, err := io.Copy(io.Discard, r)
						return azblob.UploadStreamResponse{}, err
					},
				}
				props := properties.All{
					Ingestion: properties.Ingestion{Additional: properties.Additional{Format: properties.CSV}},
					Source:    properties.SourceOptions{DontCompress: dontCompress},
				}

				_, _, err := ing.UploadReaderToBlob(t.Context(), failingSource{errSource}, props)
				if !errors.Is(err, errSource) {
					t.Fatalf("got err == %v, want it to wrap %v", err, errSource)
				}
				if calls != 1 {
					t.Fatalf("got %d upload attempts, want 1", calls)
				}
				if len(mgr.results) != 0 {
					t.Fatalf("got container results %v, want none for a source error", mgr.results)
				}
			})
		})
	}
}

// okTransport accepts every storage request.
type okTransport struct{}

func (okTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
	}
	return &http.Response{StatusCode: http.StatusCreated, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
}

// azblob takes an error that wraps io.EOF as the end of the stream, so this uses its real uploader.
func TestSourceErrorWrappingEOFIsNotTakenAsComplete(t *testing.T) {
	t.Parallel()

	errSource := fmt.Errorf("connection lost: %w", io.EOF)
	for name, tc := range map[string]struct {
		source       io.Reader
		dontCompress bool // as set by managed ingestion, which passes a stream that is already compressed
	}{
		"compressed seekable":       {failingSource{errSource}, false},
		"compressed not seekable":   {struct{ io.Reader }{failingSource{errSource}}, false},
		"uncompressed seekable":     {failingSource{errSource}, true},
		"uncompressed not seekable": {struct{ io.Reader }{failingSource{errSource}}, true},
	} {
		t.Run(name, func(t *testing.T) {
			attempts := 0
			ing := &Ingestion{
				http:       &http.Client{Transport: okTransport{}},
				bufferSize: BlockSize,
				maxBuffers: 1,
				mgr: newFakeResourceManager([]string{
					"https://account.blob.core.windows.net/container",
					"https://account.blob.core.windows.net/container2",
				}, []string{"https://account.queue.core.windows.net/queue"}, nil),
				uploadStream: func(ctx context.Context, r io.Reader, client *azblob.Client, container, blob string, o *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
					attempts++
					return client.UploadStream(ctx, container, blob, r, o)
				},
			}
			props := properties.All{
				Ingestion: properties.Ingestion{Additional: properties.Additional{Format: properties.CSV}},
				Source:    properties.SourceOptions{DontCompress: tc.dontCompress},
			}

			if _, _, err := ing.UploadReaderToBlob(t.Context(), tc.source, props); !errors.Is(err, errSource) {
				t.Fatalf("got err == %v, want it to wrap %v", err, errSource)
			}
			if attempts != 1 {
				t.Fatalf("got %d upload attempts, want 1", attempts)
			}
		})
	}
}

// pipeSource implements io.Seeker but can't seek, like an *os.File backed by a pipe.
type pipeSource struct{ *slowSource }

func (pipeSource) Seek(int64, int) (int64, error) { return 0, errors.New("illegal seek") }

func TestBlockedSourceDoesNotHangFailedUpload(t *testing.T) {
	t.Parallel()

	errUpload := errors.New("upload failed")
	seekable := func(s *slowSource) io.Reader { return s }
	containers := []string{
		"https://account.blob.core.windows.net/container",
		"https://account.blob.core.windows.net/container2",
	}
	for name, tc := range map[string]struct {
		source     func(*slowSource) io.Reader
		containers []string
		wait       time.Duration
	}{
		"seekable":              {seekable, containers, 10 * time.Second},
		"seekable last attempt": {seekable, containers[:1], 0},
		"pipe":                  {func(s *slowSource) io.Reader { return pipeSource{s} }, containers, 0},
		"only reader":           {func(s *slowSource) io.Reader { return struct{ io.Reader }{s} }, containers, 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				attempts := 0
				src := &slowSource{release: make(chan struct{}), started: make(chan struct{})}
				defer close(src.release)
				ing := &Ingestion{
					mgr: newFakeResourceManager(tc.containers, []string{"https://account.queue.core.windows.net/queue"}, nil),
					uploadStream: func(context.Context, io.Reader, *azblob.Client, string, string, *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
						attempts++
						<-src.started
						return azblob.UploadStreamResponse{}, errUpload
					},
				}

				start := time.Now()
				_, _, err := ing.UploadReaderToBlob(context.Background(), tc.source(src), properties.All{Ingestion: properties.Ingestion{Additional: properties.Additional{Format: properties.CSV}}})
				if !errors.Is(err, errUpload) {
					t.Fatalf("got err == %v, want it to wrap %v", err, errUpload)
				}
				if waited := time.Since(start); waited != tc.wait {
					t.Errorf("waited %v for the blocked source, want %v", waited, tc.wait)
				}
				if attempts != 1 || src.seeks.Load() != 0 {
					t.Errorf("got %d upload attempts and %d rewinds, want 1 and 0", attempts, src.seeks.Load())
				}
			})
		})
	}
}

// unseekableSource reports its position but can't be rewound.
type unseekableSource struct{ err error }

func (unseekableSource) Read([]byte) (int, error) { return 0, io.EOF }
func (u unseekableSource) Seek(_ int64, whence int) (int64, error) {
	if whence == io.SeekCurrent {
		return 0, nil
	}
	return 0, u.err
}

func TestRewindFailureKeepsUploadError(t *testing.T) {
	t.Parallel()

	errUpload, errSeek := errors.New("upload failed"), errors.New("seek failed")
	ing := &Ingestion{
		mgr: newFakeResourceManager([]string{
			"https://account.blob.core.windows.net/container",
			"https://account.blob.core.windows.net/container2",
		}, []string{"https://account.queue.core.windows.net/queue"}, nil),
		uploadStream: func(context.Context, io.Reader, *azblob.Client, string, string, *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
			return azblob.UploadStreamResponse{}, errUpload
		},
	}

	_, _, err := ing.UploadReaderToBlob(t.Context(), unseekableSource{errSeek}, properties.All{Ingestion: properties.Ingestion{Additional: properties.Additional{Format: properties.CSV}}})
	if !errors.Is(err, errUpload) || !errors.Is(err, errSeek) {
		t.Fatalf("got err == %v, want it to wrap both the upload and the seek error", err)
	}
}

func TestUncompressedFileUploadErrorKeepsCause(t *testing.T) {
	t.Parallel()

	errUpload := errors.New("upload failed")
	from := filepath.Join(t.TempDir(), "data.csv.gz")
	if err := os.WriteFile(from, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	ing := &Ingestion{
		mgr: newFakeResourceManager([]string{"https://account.blob.core.windows.net/container"}, []string{"https://account.queue.core.windows.net/queue"}, nil),
		uploadBlob: func(context.Context, *os.File, *azblob.Client, string, string, *azblob.UploadFileOptions) (azblob.UploadFileResponse, error) {
			return azblob.UploadFileResponse{}, errUpload
		},
	}

	_, _, err := ing.UploadLocalToBlob(t.Context(), from, properties.All{})
	if !errors.Is(err, errUpload) {
		t.Fatalf("got err == %v, want it to wrap %v", err, errUpload)
	}
}

func TestUploadErrorsRedactSASQuery(t *testing.T) {
	t.Parallel()

	const secret = "sig=super-secret-sas-token"
	errCause := errors.New("connection reset")
	transportErr := &url.Error{
		Op:  "Put",
		URL: "https://account.blob.core.windows.net/container/blob.csv.gz?sv=2020-08-04&" + secret,
		Err: errCause,
	}
	containers4 := []string{
		"https://account.blob.core.windows.net/container",
		"https://account.blob.core.windows.net/container2",
		"https://account.blob.core.windows.net/container3",
		"https://account.blob.core.windows.net/container4",
	}
	queues := []string{"https://account.queue.core.windows.net/queue"}
	props := properties.All{Ingestion: properties.Ingestion{Additional: properties.Additional{Format: properties.CSV}}}

	check := func(t *testing.T, err error) {
		t.Helper()
		if err == nil {
			t.Fatal("got nil error, want non-nil")
		}
		if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "sv=2020-08-04") {
			t.Fatalf("error message leaked query string: %q", err.Error())
		}
		if !errors.Is(err, errCause) {
			t.Fatalf("got err == %v, want it to wrap %v", err, errCause)
		}
		var urlErr *url.Error
		if !errors.As(err, &urlErr) {
			t.Fatalf("got err == %v, want *url.Error in chain", err)
		}
	}

	failStream := func(context.Context, io.Reader, *azblob.Client, string, string, *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
		return azblob.UploadStreamResponse{}, transportErr
	}

	t.Run("reader final", func(t *testing.T) {
		ing := &Ingestion{mgr: newFakeResourceManager(containers4[:1], queues, nil), uploadStream: failStream}
		_, _, err := ing.UploadReaderToBlob(t.Context(), failingSource{io.EOF}, props)
		check(t, err)
	})
	t.Run("reader retry limit", func(t *testing.T) {
		ing := &Ingestion{mgr: newFakeResourceManager(containers4, queues, nil), uploadStream: failStream}
		_, _, err := ing.UploadReaderToBlob(t.Context(), failingSource{io.EOF}, props)
		check(t, err)
	})
	t.Run("reader non-seekable", func(t *testing.T) {
		ing := &Ingestion{mgr: newFakeResourceManager(containers4[:2], queues, nil), uploadStream: failStream}
		_, _, err := ing.UploadReaderToBlob(t.Context(), io.NopCloser(strings.NewReader("a,b,c\n")), props)
		check(t, err)
	})
	t.Run("reader seek failure", func(t *testing.T) {
		ing := &Ingestion{mgr: newFakeResourceManager(containers4[:2], queues, nil), uploadStream: failStream}
		_, _, err := ing.UploadReaderToBlob(t.Context(), unseekableSource{errors.New("seek failed")}, props)
		check(t, err)
	})
	t.Run("file retry limit", func(t *testing.T) {
		from := filepath.Join(t.TempDir(), "data.csv")
		if err := os.WriteFile(from, []byte("a,b,c\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		ing := &Ingestion{mgr: newFakeResourceManager(containers4, queues, nil), uploadStream: failStream}
		_, _, err := ing.UploadLocalToBlob(t.Context(), from, props)
		check(t, err)
	})
	t.Run("file final", func(t *testing.T) {
		from := filepath.Join(t.TempDir(), "data.csv")
		if err := os.WriteFile(from, []byte("a,b,c\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		ing := &Ingestion{mgr: newFakeResourceManager(containers4[:1], queues, nil), uploadStream: failStream}
		_, _, err := ing.UploadLocalToBlob(t.Context(), from, props)
		check(t, err)
	})
}

type failOnceThenPanicReader struct {
	calls int
	err   error
}

func (r *failOnceThenPanicReader) Read(p []byte) (int, error) {
	r.calls++
	if r.calls == 1 {
		return copy(p, "a,b,c\n"), r.err
	}
	panic("source was read again after returning an error")
}

func TestSourceErrReaderReturnsFirstErrorWithoutRereading(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("first source error")
	underlying := &failOnceThenPanicReader{err: wantErr}
	r := &sourceErrReader{Reader: underlying}

	buf := make([]byte, 6)
	n, err := r.Read(buf)
	if n != 6 || !errors.Is(err, wantErr) {
		t.Fatalf("first Read: got (%d, %v), want (6, %v)", n, err, wantErr)
	}

	n, err = r.Read(buf)
	if n != 0 || !errors.Is(err, wantErr) {
		t.Fatalf("second Read: got (%d, %v), want (0, %v)", n, err, wantErr)
	}
	if underlying.calls != 1 {
		t.Fatalf("underlying Read called %d times, want 1", underlying.calls)
	}
}
