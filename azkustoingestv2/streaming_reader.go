// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"sync"
	"sync/atomic"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

type streamingRequestBody interface {
	io.ReadCloser
	closeAndWait()
}

// streamingSourceReader stops HTTP reads without closing the borrowed source.
type streamingSourceReader struct {
	source io.Reader
	closed atomic.Bool
	mu     sync.Mutex
	reads  sync.WaitGroup
}

func (r *streamingSourceReader) beginRead() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return false
	}
	r.reads.Add(1)
	return true
}

func (r *streamingSourceReader) Read(p []byte) (int, error) {
	if !r.beginRead() {
		return 0, io.ErrClosedPipe
	}
	defer r.reads.Done()
	n, err := r.source.Read(p)
	if r.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	return n, err
}

func (r *streamingSourceReader) Close() error {
	// The HTTP transport may close the body while a source read is blocked.
	r.mu.Lock()
	r.closed.Store(true)
	r.mu.Unlock()
	return nil
}

// closeAndWait is called by ingestion cleanup, before releasing the borrowed source.
// A caller-owned reader must finish its active Read; it cannot be forcibly closed.
func (r *streamingSourceReader) closeAndWait() {
	r.Close()
	r.reads.Wait()
}

// streamingGzipReader compresses on HTTP reads without closing the borrowed source.
type streamingGzipReader struct {
	streamingSourceReader
	output bytes.Buffer
	writer *gzip.Writer
	buffer [ingestoptions.StreamCompressionBufferSize]byte
	err    error
}

func newStreamingGzipReader(source io.Reader) *streamingGzipReader {
	r := &streamingGzipReader{streamingSourceReader: streamingSourceReader{source: source}}
	r.writer = gzip.NewWriter(&r.output)
	return r
}

func (r *streamingGzipReader) Read(p []byte) (int, error) {
	if !r.beginRead() {
		return 0, io.ErrClosedPipe
	}
	defer r.reads.Done()
	if len(p) == 0 {
		return 0, nil
	}
	for r.output.Len() == 0 {
		if r.closed.Load() {
			return 0, io.ErrClosedPipe
		}
		if r.err != nil {
			return 0, r.err
		}
		n, readErr := r.source.Read(r.buffer[:])
		if r.closed.Load() {
			return 0, io.ErrClosedPipe
		}
		if n > 0 {
			if _, writeErr := r.writer.Write(r.buffer[:n]); writeErr != nil {
				r.err = errors.Join(writeErr, readErr, r.writer.Close())
			}
		}
		if r.err == nil && readErr != nil {
			closeErr := r.writer.Close()
			if readErr == io.EOF && closeErr == nil {
				r.err = io.EOF
			} else if readErr == io.EOF {
				r.err = closeErr
			} else {
				r.err = errors.Join(readErr, closeErr)
			}
		}
		if n == 0 && readErr == nil {
			return 0, nil
		}
	}
	return r.output.Read(p)
}
