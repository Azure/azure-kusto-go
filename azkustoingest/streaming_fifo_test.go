//go:build linux || darwin

package azkustoingest

import (
	"context"
	"net/http"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/Azure/azure-kusto-go/azkustodata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Opening a named pipe with no writer blocks, so these calls only return if the destination is checked first.
func TestFromFileInvalidTableDoesNotOpenSource(t *testing.T) {
	fifo := filepath.Join(t.TempDir(), "data.csv")
	require.NoError(t, syscall.Mkfifo(fifo, 0o600))

	kcsb := azkustodata.NewConnectionStringBuilder("https://fifo.westus.kusto.windows.net").WithApplicationToken("app", "token")
	opts := []Option{WithDefaultDatabase("db"), WithDefaultTable("t"), WithHttpClient(&http.Client{Transport: failingTransport{t: t}})}
	streaming, err := NewStreaming(kcsb, opts...)
	require.NoError(t, err)
	defer streaming.Close()
	managed, err := NewManaged(kcsb, opts...)
	require.NoError(t, err)
	defer managed.Close()

	calls := map[string]func() error{
		"Streaming a/b":   func() error { _, err := streaming.FromFile(context.Background(), fifo, Table("a/b")); return err },
		"Streaming ..":    func() error { _, err := streaming.FromFile(context.Background(), fifo, Table("..")); return err },
		"Managed a/b":     func() error { _, err := managed.FromFile(context.Background(), fifo, Table("a/b")); return err },
		"Streaming empty": func() error { _, err := streaming.FromFile(context.Background(), fifo, Table("")); return err },
		"Managed empty":   func() error { _, err := managed.FromFile(context.Background(), fifo, Table("")); return err },
	}
	for name, call := range calls {
		done := make(chan error, 1)
		go func() { done <- call() }()
		select {
		case err := <-done:
			require.Error(t, err, name)
			assert.Contains(t, err.Error(), "invalid database or table name", name)
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: blocked opening the source file", name)
		}
	}
}
