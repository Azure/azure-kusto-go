// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"context"
	"io"
	"log/slog"
	"sync"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/upload"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/utils"
)

type cancelableSourceReader struct {
	streamingSourceReader
	upload.ReadAborter
	closer    io.Closer
	closeOnce sync.Once
	closeErr  error
}

func (r *cancelableSourceReader) Close() error {
	r.closeOnce.Do(func() {
		r.streamingSourceReader.Close()
		r.closeErr = r.closer.Close()
	})
	return r.closeErr
}

type cancelableSourceReadSeeker struct {
	*cancelableSourceReader
	seeker io.Seeker
}

func (r *cancelableSourceReadSeeker) Seek(offset int64, whence int) (int64, error) {
	return r.seeker.Seek(offset, whence)
}

func newCancelableSourceReader(ctx context.Context, stream io.ReadCloser) (io.ReadCloser, func()) {
	reader := &cancelableSourceReader{
		streamingSourceReader: streamingSourceReader{source: stream},
		closer:                stream,
	}
	// Normal source cleanup reports any retained close error.
	reader.ReadAborter = func() { _ = reader.Close() }
	var wrapped io.ReadCloser = reader
	if seeker, ok := stream.(io.Seeker); ok {
		wrapped = &cancelableSourceReadSeeker{cancelableSourceReader: reader, seeker: seeker}
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		reader.ReadAborter()
	})
	return wrapped, func() {
		if !stop() {
			<-done
		}
		reader.closeAndWait()
	}
}

func closeIngestionSource(source ingestoptions.IngestionSource, logger *slog.Logger) {
	// Internal wrappers borrow the source; the outer ingestion call owns cleanup.
	switch s := source.(type) {
	case *ingestoptions.FileSource:
		if s == nil {
			return
		}
	case *ingestoptions.StreamSource:
		if s == nil {
			return
		}
	default:
		return
	}
	if err := source.Close(); err != nil {
		logger.Warn("failed to close ingestion source", "sourceId", source.SourceID(), "error", utils.SafeError(err))
	}
}
