//go:build linux || darwin

package queued

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingest/internal/properties"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
)

// A named pipe with an idle writer blocks the gzip producer in Read, so a failed upload must not wait for it.
func TestBlockedFileDoesNotHangFailedUpload(t *testing.T) {
	t.Parallel()

	fifo := filepath.Join(t.TempDir(), "data.csv")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	writer, err := os.OpenFile(fifo, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()

	errUpload := errors.New("upload failed")
	ing := &Ingestion{
		mgr: newFakeResourceManager([]string{"https://account.blob.core.windows.net/container"}, []string{"https://account.queue.core.windows.net/queue"}, nil),
		uploadStream: func(context.Context, io.Reader, *azblob.Client, string, string, *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
			return azblob.UploadStreamResponse{}, errUpload
		},
	}

	done := make(chan error, 1)
	go func() {
		_, _, err := ing.UploadLocalToBlob(context.Background(), fifo, properties.All{})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, errUpload) {
			t.Fatalf("got err == %v, want it to wrap %v", err, errUpload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the failed upload is still waiting for the source file")
	}
}
