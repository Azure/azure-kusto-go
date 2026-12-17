// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package upload

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

type loggingTransport func(*http.Request) (*http.Response, error)

func (f loggingTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestUploadFailureLogsOmitCredentials(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		t.Run(method.String(), func(t *testing.T) {
			var logs bytes.Buffer
			storageError := &azcore.ResponseError{StatusCode: http.StatusForbidden, ErrorCode: "SAS_SECRET KEY_SECRET"}
			transport := loggingTransport(func(req *http.Request) (*http.Response, error) {
				if req.URL.Query().Get("sig") != "SAS_SECRET" {
					t.Error("upload request lost its SAS credential")
				}
				storageError.RawResponse = &http.Response{StatusCode: http.StatusForbidden, Request: req, Body: http.NoBody}
				return nil, storageError
			})
			uploader := newTestUploader(t, method,
				[]string{"https://account.blob.core.windows.net/container?sig=SAS_SECRET"},
				WithUploaderHTTPClient(&http.Client{Transport: transport}))
			logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			uploader.logger, uploader.ContainerUploaderBase.logger = logger, logger
			source := ingestoptions.NewStreamSource(io.NopCloser(strings.NewReader("data")), ingestoptions.FormatCSV)
			defer source.Close()
			_, err := uploader.Upload(context.Background(), source)
			if !errors.Is(err, storageError) {
				t.Fatalf("original upload failure was not preserved: %T", err)
			}
			if !strings.Contains(logs.String(), "upload attempt failed") ||
				!strings.Contains(logs.String(), "httpStatusCode=403") ||
				!strings.Contains(logs.String(), source.SourceID().String()) {
				t.Fatal("upload log lost safe failure diagnostics")
			}
			for _, secret := range []string{"SAS_SECRET", "KEY_SECRET"} {
				if strings.Contains(logs.String(), secret) {
					t.Fatal("upload logs exposed SAS or key credentials")
				}
			}
			if !strings.Contains(logs.String(), fmt.Sprintf("%T", err)) {
				t.Fatal("upload log lost the error type")
			}
		})
	}
}
