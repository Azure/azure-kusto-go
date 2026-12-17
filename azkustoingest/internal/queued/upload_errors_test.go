package queued

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/Azure/azure-kusto-go/azkustoingest/internal/properties"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
)

// failingSource is a seekable source whose reads return data and then an error.
type failingSource struct{ err error }

func (f failingSource) Read(p []byte) (int, error)     { return copy(p, "a,b,c\n"), f.err }
func (f failingSource) Seek(int64, int) (int64, error) { return 0, nil }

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
			upload uploadStream
			want   error
		}{
			"source error":  {readAll, errSource},
			"upload unread": {failUnread, errUpload},
		} {
			newIngestion := func() *Ingestion {
				return &Ingestion{
					uploadStream: tc.upload,
					mgr:          newFakeResourceManager(containers[:count], []string{"https://account.queue.core.windows.net/queue"}, nil),
				}
			}

			t.Run(name+" from reader "+string(rune('0'+count)), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					_, _, err := newIngestion().UploadReaderToBlob(t.Context(), failingSource{errSource}, props)
					if !errors.Is(err, tc.want) {
						t.Fatalf("got err == %v, want it to wrap %v", err, tc.want)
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
					_, _, err := newIngestion().UploadLocalToBlob(t.Context(), from, props)
					if !errors.Is(err, tc.want) {
						t.Fatalf("got err == %v, want it to wrap %v", err, tc.want)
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

func (s *slowSource) Seek(int64, int) (int64, error) {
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

	synctest.Test(t, func(t *testing.T) {
		errSource := errors.New("source read failed")
		calls := 0
		ing := &Ingestion{
			mgr: newFakeResourceManager([]string{
				"https://account.blob.core.windows.net/container",
				"https://account.blob.core.windows.net/container2",
				"https://account.blob.core.windows.net/container3",
			}, []string{"https://account.queue.core.windows.net/queue"}, nil),
			uploadStream: func(_ context.Context, r io.Reader, _ *azblob.Client, _ string, _ string, _ *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
				calls++
				_, err := io.Copy(io.Discard, r)
				return azblob.UploadStreamResponse{}, err
			},
		}

		_, _, err := ing.UploadReaderToBlob(t.Context(), failingSource{errSource}, properties.All{Ingestion: properties.Ingestion{Additional: properties.Additional{Format: properties.CSV}}})
		if !errors.Is(err, errSource) {
			t.Fatalf("got err == %v, want it to wrap %v", err, errSource)
		}
		if calls != 1 {
			t.Fatalf("got %d upload attempts, want 1", calls)
		}
	})
}

type unseekableSource struct{ err error }

func (unseekableSource) Read([]byte) (int, error)         { return 0, io.EOF }
func (u unseekableSource) Seek(int64, int) (int64, error) { return 0, u.err }

func TestRewindFailureKeepsUploadError(t *testing.T) {
	t.Parallel()

	errUpload, errSeek := errors.New("upload failed"), errors.New("seek failed")
	ing := &Ingestion{
		mgr: newFakeResourceManager([]string{"https://account.blob.core.windows.net/container"}, []string{"https://account.queue.core.windows.net/queue"}, nil),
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
