// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package upload

import (
	"io"
	"os"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

func remainingUploadSize(stream io.Reader) (int64, error) {
	if sizer, ok := stream.(interface{ Len() int }); ok {
		return int64(sizer.Len()), nil
	}
	if file, ok := stream.(interface {
		Stat() (os.FileInfo, error)
		io.Seeker
	}); ok {
		info, err := file.Stat()
		if err != nil {
			return -1, err
		}
		if info.Mode().IsRegular() {
			offset, err := file.Seek(0, io.SeekCurrent)
			if err != nil {
				return -1, err
			}
			if offset >= info.Size() {
				return 0, nil
			}
			return info.Size() - offset, nil
		}
	}
	return -1, nil
}

type uploadSourceValidator interface {
	ValidateUploadSource() error
}

type uploadSourceReader struct {
	reader   io.Reader
	name     string
	read     int64
	err      error
	validate func() error
}

func (r *uploadSourceReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.err != nil {
		return 0, r.err
	}
	n, err := r.reader.Read(p)
	r.read += int64(n)
	if r.validate != nil {
		if validationErr := r.validate(); validationErr != nil {
			r.err = validationErr
			return 0, r.err
		}
	}
	switch {
	case err != nil && err != io.EOF:
		r.err = ingestoptions.NewUploadFailedError(ingestoptions.UploadErrorSourceNotReadable, r.name, err)
	case err == io.EOF && r.read == 0:
		r.err = ingestoptions.NewUploadFailedError(ingestoptions.UploadErrorSourceIsEmpty, r.name, nil)
	}
	if r.err != nil {
		return n, r.err
	}
	return n, err
}
