// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package utils

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

// SafeError logs classification only; error messages and URLs can contain credentials.
func SafeError(err error) slog.Value {
	if err == nil {
		return slog.AnyValue(nil)
	}
	attrs := []slog.Attr{slog.String("type", fmt.Sprintf("%T", err))}
	var status int
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		var details *ingestoptions.IngestError
		switch e := cause.(type) {
		case *ingestoptions.IngestError:
			details = e
		case *ingestoptions.IngestClientError:
			details = &e.IngestError
		case *ingestoptions.IngestRequestError:
			details = &e.IngestError
		case *ingestoptions.IngestServiceError:
			details = &e.IngestError
		case *ingestoptions.UploadFailedError:
			details = &e.IngestError
		case *ingestoptions.IngestSizeLimitExceededError:
			details = &e.IngestError
		case *ingestoptions.InvalidUploadStreamError:
			details = &e.IngestError
		}
		if details != nil {
			status = details.HTTPStatusCode
			attrs = append(attrs, slog.Bool("permanent", details.IsPermanent))
			if details.FailureCode != 0 {
				attrs = append(attrs, slog.Int("failureCode", details.FailureCode))
			}
			break
		}
	}
	var responseError *azcore.ResponseError
	if status == 0 && errors.As(err, &responseError) && responseError != nil {
		status = responseError.StatusCode
	}
	if status != 0 {
		attrs = append(attrs, slog.Int("httpStatusCode", status))
	}
	switch {
	case errors.Is(err, context.Canceled):
		attrs = append(attrs, slog.String("reason", "canceled"))
	case errors.Is(err, context.DeadlineExceeded):
		attrs = append(attrs, slog.String("reason", "deadline exceeded"))
	}
	return slog.GroupValue(attrs...)
}
