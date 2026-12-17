package azkustodata

import (
	"context"
	goErrors "errors"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

func TestStreamIngestKeepsPayloadReadError(t *testing.T) {
	t.Parallel()

	transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		_, err := io.ReadAll(req.Body)
		return nil, err
	})
	client, err := New(NewConnectionStringBuilder("https://source-error.kusto.windows.net"), WithHttpClient(&http.Client{Transport: transport}))
	require.NoError(t, err)
	conn := client.conn.(*Conn)
	conn.endpointValidated.Store(true)

	errSource := goErrors.New("source read failed")
	err = conn.StreamIngest(context.Background(), "db", "t", errReader{errSource}, testStreamFormat{}, "", "", false)
	require.ErrorIs(t, err, errSource)
}
