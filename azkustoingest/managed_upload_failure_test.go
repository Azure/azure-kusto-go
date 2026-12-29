package azkustoingest

import (
	"context"
	goErrors "errors"
	"io"
	"math/rand"
	"testing"
	"testing/synctest"

	"github.com/Azure/azure-kusto-go/azkustodata"
	v1 "github.com/Azure/azure-kusto-go/azkustodata/query/v1"
	"github.com/Azure/azure-kusto-go/azkustoingest/internal/properties"
	"github.com/Azure/azure-kusto-go/azkustoingest/internal/resources"
	"github.com/stretchr/testify/require"
)

// Inside a synctest bubble a producer left blocked on its pipe fails the test.
func TestManagedReleasesCompressorWhenQueuedUploadFails(t *testing.T) {
	client := mockClient{
		endpoint: "https://test.kusto.windows.net",
		onMgmt: func(context.Context, string, azkustodata.Statement, ...azkustodata.QueryOption) (v1.Dataset, error) {
			return nil, nil
		},
	}
	ingestion, err := newFromClient(client, &Ingestion{db: "defaultDb", table: "defaultTable"})
	require.NoError(t, err)
	errUpload := goErrors.New("upload failed")
	ingestion.fs = resources.FsMock{
		OnReader: func(context.Context, io.Reader, properties.All) (string, int64, error) {
			return "", 0, errUpload
		},
	}
	managed := Managed{queued: ingestion, streaming: &Streaming{db: "defaultDb", table: "defaultTable", client: client}}

	data := make([]byte, 16<<20)
	_, _ = rand.New(rand.NewSource(1)).Read(data)

	synctest.Test(t, func(t *testing.T) {
		_, err := managed.FromReader(t.Context(), &onlyReader{data: data})
		require.ErrorIs(t, err, errUpload)
	})
}

type onlyReader struct{ data []byte }

func (r *onlyReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}
