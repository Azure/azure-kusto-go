// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package upload

import (
	"io"
	"net/http"
	"sync"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
)

// ReadAborter lets the ingestion owner unblock an upload's active source read.
// Embed it only in SDK-owned sources or readers; aborting may close the input.
type ReadAborter func()

func (abort ReadAborter) abortUploadRead() { abort() }

type uploadReadAborter interface {
	abortUploadRead()
}

// PreserveReadAborter forwards an owner's abort capability through a borrowed reader.
func PreserveReadAborter(reader io.ReadCloser, owner io.Reader) io.ReadCloser {
	if aborter, ok := owner.(uploadReadAborter); ok {
		return struct {
			io.ReadCloser
			ReadAborter
		}{reader, aborter.abortUploadRead}
	}
	return reader
}

type uploadAttemptReader struct {
	reader io.Reader
	abort  func()

	mu      sync.Mutex
	reading bool
	stopped bool
	aborted bool
}

func (r *uploadAttemptReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return 0, io.EOF
	}
	r.reading = true
	r.mu.Unlock()

	n, err := r.reader.Read(p)
	r.mu.Lock()
	r.reading = false
	stopped := r.stopped
	r.mu.Unlock()
	if stopped {
		// Shutdown must not replace the original upload failure with a read error.
		return 0, io.EOF
	}
	return n, err
}

func (r *uploadAttemptReader) stop() func() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil
	}
	r.stopped = true
	if r.reading && r.abort != nil {
		r.aborted = true
		return r.abort
	}
	return nil
}

func (r *uploadAttemptReader) wasAborted() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.aborted
}

type uploadFailurePolicy struct {
	stop func()
}

func (p uploadFailurePolicy) Do(req *policy.Request) (*http.Response, error) {
	response, err := req.Next()
	if err != nil || response != nil && response.StatusCode >= http.StatusBadRequest {
		p.stop()
	}
	return response, err
}
