package queued

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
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
