// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package utils

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

type unprintableError struct{}

func (unprintableError) Error() string { panic("error text must not be evaluated for logging") }

func TestSafeErrorOmitsCredentialBearingMessages(t *testing.T) {
	const secrets = "https://account.blob.core.windows.net/container/file.csv?sig=SAS_SECRET;KEY_SECRET standalone=SAS_SECRET"
	serviceError := ingestoptions.NewIngestServiceError(secrets, errors.New(secrets), 503, secrets)
	serviceError.HTTPStatusCode = 520
	for _, tc := range []struct {
		name   string
		err    error
		status float64
	}{
		{"unstructured", errors.New(secrets), 0},
		{"wrapped-ingestion", fmt.Errorf("request failed: %w", serviceError), 520},
		{"wrapped-storage", fmt.Errorf("upload failed: %w", &azcore.ResponseError{
			StatusCode: 403, ErrorCode: secrets,
		}), 403},
		{"canceled", errors.Join(errors.New(secrets), context.Canceled), 0},
		{"unprintable", unprintableError{}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, jsonFormat := range []bool{false, true} {
				var output bytes.Buffer
				var handler slog.Handler = slog.NewTextHandler(&output, nil)
				if jsonFormat {
					handler = slog.NewJSONHandler(&output, nil)
				}
				slog.New(handler).Warn("request failed", "error", SafeError(tc.err))
				for _, secret := range []string{"SAS_SECRET", "KEY_SECRET", "https://"} {
					if bytes.Contains(output.Bytes(), []byte(secret)) {
						t.Fatalf("log exposed credentials: %s", output.Bytes())
					}
				}
				if jsonFormat {
					var record struct {
						Error map[string]any
					}
					if err := json.Unmarshal(output.Bytes(), &record); err != nil {
						t.Fatal(err)
					}
					if record.Error["type"] == "" || record.Error["type"] == nil {
						t.Fatal("safe diagnostics must retain the error type")
					}
					if tc.status != 0 && record.Error["httpStatusCode"] != tc.status {
						t.Fatalf("HTTP status was lost: %v", record.Error)
					}
					if tc.name == "wrapped-ingestion" &&
						(record.Error["permanent"] != false || record.Error["failureCode"] != float64(503)) {
						t.Fatalf("ingestion error classification was lost: %v", record.Error)
					}
					if tc.name == "canceled" && record.Error["reason"] != "canceled" {
						t.Fatalf("cancellation classification was lost: %v", record.Error)
					}
				}
			}
		})
	}
}
