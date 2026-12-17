// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"bytes"
	"context"
	"io"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/upload"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/validation"
)

type managedLocalSource struct {
	ingestoptions.LocalSource
	prefix      []byte
	remainder   io.Reader
	reader      io.ReadCloser
	raw         *managedSourceReader
	compression ingestoptions.CompressionType
}

func (s *managedLocalSource) CompressionType() ingestoptions.CompressionType {
	return s.compression
}

func (s *managedLocalSource) ShouldCompress() bool { return false }

func (s *managedLocalSource) GenerateBlobName() string {
	return ingestoptions.GenerateBlobName(s)
}

func (s *managedLocalSource) close() { _ = s.reader.Close() }

// ValidateUploadSource checks original input, since even empty input produces gzip bytes.
func (s *managedLocalSource) ValidateUploadSource() error {
	if s.raw.eof && s.raw.read == 0 {
		return ingestoptions.NewUploadFailedError(ingestoptions.UploadErrorSourceIsEmpty, s.Name(), nil)
	}
	return nil
}

type managedSourceReader struct {
	ctx    context.Context
	source io.Reader
	read   int64
	eof    bool
}

func (r *managedSourceReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.source.Read(p)
	r.read += int64(n)
	r.eof = err == io.EOF
	if cancelled := r.ctx.Err(); cancelled != nil {
		return n, cancelled
	}
	return n, err
}

func (s *managedLocalSource) Data() (io.ReadCloser, error) {
	if s.remainder != nil {
		reader := io.NopCloser(io.MultiReader(bytes.NewReader(s.prefix), s.remainder))
		return upload.PreserveReadAborter(reader, s.raw.source), nil
	}
	return managedReplayReader{bytes.NewReader(s.prefix)}, nil
}

type managedReplayReader struct {
	*bytes.Reader
}

func (managedReplayReader) Close() error { return nil }

func (c *ManagedStreamingIngestClient) prepareLocalSource(ctx context.Context, source ingestoptions.LocalSource) (*managedLocalSource, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	stream, err := source.Data()
	if err != nil {
		return nil, false, ingestoptions.NewIngestClientError("failed to get source data", err, true)
	}
	if validation.IsNil(stream) {
		return nil, false, ingestoptions.NewIngestClientError("source data cannot be nil", nil, true)
	}
	raw := &managedSourceReader{ctx: ctx, source: stream}
	compression := source.CompressionType()
	var reader io.ReadCloser = &streamingSourceReader{source: raw}
	if source.ShouldCompress() {
		reader = newStreamingGzipReader(raw)
		compression = ingestoptions.CompressionGZip
	}

	// Bound the prefix by both the policy threshold and the streaming buffer cap.
	limit := max(int64(0), min(ingestoptions.StreamingMaxRequestBodySize,
		int64(float64(ingestoptions.StreamingMaxRequestBodySize)*c.policy.DataSizeFactor())))
	data, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		_ = reader.Close()
		return nil, false, ingestoptions.NewIngestClientError("failed to read source data", err, false)
	}
	if err := ctx.Err(); err != nil {
		_ = reader.Close()
		return nil, false, err
	}
	prepared := &managedLocalSource{LocalSource: source, prefix: data,
		reader: reader, raw: raw, compression: compression}
	useQueued := int64(len(data)) > limit || c.shouldUseQueuedBySize(int64(len(data)))
	if int64(len(data)) > limit {
		prepared.remainder = reader
	}
	return prepared, useQueued, nil
}
