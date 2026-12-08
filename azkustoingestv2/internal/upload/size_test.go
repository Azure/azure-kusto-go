// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package upload

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

func TestUploadSourceValidation(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		for _, format := range []ingestoptions.DataFormat{ingestoptions.FormatCSV, ingestoptions.FormatParquet} {
			for _, file := range []bool{false, true} {
				for _, tc := range []struct {
					name    string
					payload string
					code    ingestoptions.UploadErrorCode
				}{
					{"empty", "", ingestoptions.UploadErrorSourceIsEmpty},
					{"nonempty", "123456789", ""},
				} {
					t.Run(fmt.Sprintf("%s/%s/file=%v/%s", method, format, file, tc.name), func(t *testing.T) {
						requests := make(chan uploadRequest, 16)
						server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							recordUpload(t, requests, w, r)
						}))
						defer server.Close()
						var source ingestoptions.LocalSource
						if file {
							path := filepath.Join(t.TempDir(), "input")
							if err := os.WriteFile(path, []byte(tc.payload), 0600); err != nil {
								t.Fatal(err)
							}
							source = ingestoptions.NewFileSource(path, format)
						} else {
							source = ingestoptions.NewStreamSource(
								io.NopCloser(iotest.OneByteReader(strings.NewReader(tc.payload))), format)
						}
						t.Cleanup(func() { _ = source.Close() })
						u := newTestUploader(t, method, []string{server.URL + "/container"})
						blob, err := u.Upload(context.Background(), source)
						if tc.code != "" {
							var uploadErr *ingestoptions.UploadFailedError
							if blob != nil || !errors.As(err, &uploadErr) || uploadErr.ErrorCode != tc.code {
								t.Fatalf("expected %s, got blob=%v err=%v", tc.code, blob, err)
							}
							if file && len(requests) != 0 {
								t.Fatalf("known invalid file reached storage: %d requests", len(requests))
							}
							return
						}
						if err != nil {
							t.Fatal(err)
						}
						var uploaded []byte
						for len(requests) > 0 {
							req := <-requests
							if req.query.Get("action") == "append" ||
								method == ingestoptions.UploadMethodStorage && req.query.Get("comp") != "blocklist" {
								uploaded = append(uploaded, req.body...)
							}
						}
						if source.ShouldCompress() {
							reader, err := gzip.NewReader(bytes.NewReader(uploaded))
							if err != nil {
								t.Fatal(err)
							}
							uploaded, err = io.ReadAll(reader)
							_ = reader.Close()
							if err != nil {
								t.Fatal(err)
							}
						}
						if string(uploaded) != tc.payload {
							t.Fatalf("uploaded %q, want %q", uploaded, tc.payload)
						}
					})
				}
			}
		}
	}
}

type largeReportedUploadReader struct {
	io.ReadCloser
}

func (largeReportedUploadReader) Len() int {
	size := int64(4)*1024*1024*1024 + 1
	return int(size)
}

func TestUploadWithoutSizeCap(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		for _, knownSize := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/known=%t", method, knownSize), func(t *testing.T) {
				if knownSize && strconv.IntSize < 64 {
					t.Skip("reported size above 4 GiB requires 64-bit int")
				}
				requests := make(chan uploadRequest, 16)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					recordUpload(t, requests, w, r)
				}))
				defer server.Close()
				var reader io.ReadCloser = io.NopCloser(strings.NewReader("data"))
				if knownSize {
					reader = largeReportedUploadReader{reader}
				}
				source := ingestoptions.NewStreamSource(reader, ingestoptions.FormatCSV)
				u := newTestUploader(t, method, []string{server.URL + "/container"})
				blob, err := u.Upload(t.Context(), source)
				if err != nil || blob == nil || len(requests) == 0 {
					t.Fatalf("uncapped upload failed: blob=%v err=%v requests=%d", blob, err, len(requests))
				}
			})
		}
	}
	}

func TestUploadSourceReaderPreservesErrors(t *testing.T) {
	want := errors.New("source read failed")
	checked := &uploadSourceReader{
		reader: io.MultiReader(strings.NewReader("data"), iotest.ErrReader(want)),
		name:   "input",
	}
	_, err := io.ReadAll(checked)
	if !errors.Is(err, want) {
		t.Fatalf("upload reader hid source error: %v", err)
	}
}
