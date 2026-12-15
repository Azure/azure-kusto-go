// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package upload

import (
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/config"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/resources"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/utils"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/validation"
)

// Uploader defines the interface for uploading data sources to blob storage.
type Uploader interface {
	io.Closer

	// Upload uploads a single local source to blob storage and returns a BlobSource.
	Upload(ctx context.Context, source ingestoptions.LocalSource) (*ingestoptions.BlobSource, error)

	// UploadMany uploads multiple local sources to blob storage.
	UploadMany(ctx context.Context, sources []ingestoptions.LocalSource) (*ingestoptions.UploadResults, error)
}

// selectContainersFunc is the function type for selecting containers.
type selectContainersFunc func(ctx context.Context, method ingestoptions.UploadMethod) (*resources.RoundRobinContainerList, error)

const maxUploadAttempts = 3

// ContainerUploaderBase provides common upload functionality with retry and container cycling.
type ContainerUploaderBase struct {
	maxConcurrency      int
	dataLakeConcurrency int
	configCache         config.ConfigurationCache
	uploadMethod        ingestoptions.UploadMethod
	selectContainers    selectContainersFunc
	tokenCredential     azcore.TokenCredential
	clientOptions       policy.ClientOptions

	logger *slog.Logger
}

// NewContainerUploaderBase creates a new ContainerUploaderBase.
func NewContainerUploaderBase(
	maxConcurrency int,
	dataLakeConcurrency int,
	configCache config.ConfigurationCache,
	uploadMethod ingestoptions.UploadMethod,
) *ContainerUploaderBase {
	return &ContainerUploaderBase{
		maxConcurrency:      maxConcurrency,
		dataLakeConcurrency: dataLakeConcurrency,
		configCache:         configCache,
		uploadMethod:        uploadMethod,
		logger:              slog.Default(),
	}
}

// Upload uploads a single local source with retry and container cycling.
func (u *ContainerUploaderBase) Upload(ctx context.Context, source ingestoptions.LocalSource) (*ingestoptions.BlobSource, error) {
	// Validate source
	stream, err := source.Data()
	if err != nil {
		return nil, ingestoptions.NewUploadFailedError(
			ingestoptions.UploadErrorSourceNotReadable, source.Name(), err,
		)
	}
	if validation.IsNil(stream) {
		return nil, ingestoptions.NewUploadFailedError(
			ingestoptions.UploadErrorSourceIsNull, source.Name(), nil,
		)
	}

	name := source.GenerateBlobName()
	validator, validatesSource := source.(uploadSourceValidator)
	if validatesSource {
		if err := validator.ValidateUploadSource(); err != nil {
			return nil, err
		}
	}

	size, err := remainingUploadSize(stream)
	if err != nil {
		return nil, ingestoptions.NewUploadFailedError(ingestoptions.UploadErrorSourceNotReadable, source.Name(), err)
	}
	if size == 0 {
		return nil, ingestoptions.NewUploadFailedError(ingestoptions.UploadErrorSourceIsEmpty, source.Name(), nil)
	}

	// Get containers
	containers, err := u.selectContainers(ctx, u.uploadMethod)
	if err != nil {
		return nil, err
	}
	if containers.Len() == 0 {
		return nil, ingestoptions.NewIngestClientError("no upload containers available", nil, true)
	}

	effectiveCompression := source.CompressionType()
	if source.ShouldCompress() {
		effectiveCompression = ingestoptions.CompressionGZip
	}

	// Upload with retries and container cycling
	blobSource, err := u.uploadWithRetries(ctx, source, name, stream, containers, effectiveCompression, source.Format())
	if err != nil {
		return nil, err
	}

	return blobSource, nil
}

// UploadMany uploads multiple sources concurrently.
func (u *ContainerUploaderBase) UploadMany(ctx context.Context, sources []ingestoptions.LocalSource) (*ingestoptions.UploadResults, error) {
	results := &ingestoptions.UploadResults{
		Results: make([]ingestoptions.UploadResult, len(sources)),
	}

	concurrency := u.maxConcurrency
	if concurrency <= 0 {
		concurrency = 1
	}
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup

	for i, src := range sources {
		wg.Add(1)
		go func(idx int, s ingestoptions.LocalSource) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			blobSrc, err := u.Upload(ctx, s)
			if err != nil {
				results.Results[idx] = ingestoptions.UploadResult{
					Error: err,
				}
			} else {
				results.Results[idx] = ingestoptions.UploadResult{
					BlobSource: blobSrc,
				}
			}
		}(i, src)
	}

	wg.Wait()
	for _, result := range results.Results {
		if result.IsSuccess() {
			results.SuccessCount++
		} else {
			results.FailureCount++
		}
	}
	return results, nil
}

// Close closes the base uploader.
func (u *ContainerUploaderBase) Close() error {
	return nil
}

// uploadWithRetries performs the actual upload with retry logic and container cycling.
func (u *ContainerUploaderBase) uploadWithRetries(
	ctx context.Context,
	source ingestoptions.LocalSource,
	name string,
	stream io.Reader,
	containers *resources.RoundRobinContainerList,
	compression ingestoptions.CompressionType,
	format ingestoptions.DataFormat,
) (*ingestoptions.BlobSource, error) {
	var lastErr error
	seeker, seekable := stream.(io.Seeker)
	var abort func()
	if owner, ok := source.(uploadReadAborter); ok {
		abort = owner.abortUploadRead
	} else if owner, ok := stream.(uploadReadAborter); ok {
		abort = owner.abortUploadRead
	}
	destinations := containers.Ranked()
	attemptLimit := min(len(destinations), maxUploadAttempts)

	for attempt := 0; attempt < attemptLimit; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if attempt > 0 {
			if _, err := seeker.Seek(0, io.SeekStart); err != nil {
				return nil, fmt.Errorf("rewind upload stream: %w", errors.Join(lastErr, err))
			}
		}
		container := destinations[attempt]

		blobPath := container.BuildBlobPath(name, compression)
		u.logger.Debug("uploading to container",
			"attempt", attempt+1,
			"method", container.UploadMethod,
			"sourceId", source.SourceID(),
		)

		input := &uploadAttemptReader{reader: stream, abort: abort}
		checked := &uploadSourceReader{
			reader: input, name: source.Name(),
		}
		if validator, ok := source.(uploadSourceValidator); ok {
			checked.validate = validator.ValidateUploadSource
		}
		buffered := bufio.NewReader(checked)
		_, err := buffered.Peek(1)
		if err == nil {
			err = u.uploadToContainer(ctx, blobPath, buffered, container, source.ShouldCompress(), input)
		}
		if checked.err != nil {
			err = checked.err
		}
		if err != nil {
			lastErr = err
			u.logger.Warn("upload attempt failed",
				"attempt", attempt+1,
				"error", utils.SafeError(err),
			)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if checked.err != nil {
				return nil, checked.err
			}
			var uploadError *ingestoptions.UploadFailedError
			if errors.As(err, &uploadError) && uploadError.IsPermanent {
				return nil, err
			}
			var clientError *ingestoptions.IngestClientError
			if errors.As(err, &clientError) && clientError.IsPermanent {
				return nil, err
			}
			containers.ReportResult(container, false)
			if input.wasAborted() {
				return nil, ingestoptions.NewIngestClientError("upload failed after closing active source input; cannot retry the closed source", err, true)
			}
			if attempt+1 >= attemptLimit {
				break
			}
			if !seekable {
				return nil, ingestoptions.NewIngestClientError("cannot retry upload of a non-seekable stream", err, true)
			}

			continue
		}

		containers.ReportResult(container, true)
		blobSrc, err := ingestoptions.NewBlobSource(blobPath, format,
			ingestoptions.WithBlobCompression(compression),
			ingestoptions.WithBlobSourceID(source.SourceID()),
		)
		if err != nil {
			return nil, err
		}
		blobSrc.BlobExactSize = max(0, source.Size())
		return blobSrc, nil
	}

	if lastErr == nil {
		lastErr = ingestoptions.NewIngestClientError("upload failed after all retries", nil, false)
	}
	return nil, lastErr
}

func (u *ContainerUploaderBase) uploadToContainer(ctx context.Context, blobPath string, stream io.Reader, container *resources.ExtendedContainerInfo, compress bool, input *uploadAttemptReader) error {
	ctx, cancel := context.WithTimeout(ctx, ingestoptions.BlobUploadTimeout)
	defer cancel()
	options := u.clientOptions

	var pr *io.PipeReader
	var pw *io.PipeWriter
	var done chan struct{}
	if compress {
		pr, pw = io.Pipe()
		done = make(chan struct{})
	}
	stop := func() {
		abort := input.stop()
		if pw != nil {
			// Wake the storage SDK's reader, even if a failed request has not
			// returned from UploadStream yet. EOF preserves the HTTP failure.
			_ = pw.Close()
		}
		if abort != nil {
			abort()
		}
	}
	callbackDone := make(chan struct{})
	stopCallback := context.AfterFunc(ctx, func() {
		defer close(callbackDone)
		stop()
	})
	defer func() {
		stop()
		if pr != nil {
			_ = pr.Close()
		}
		if !stopCallback() {
			<-callbackDone
		}
		if done != nil {
			<-done
		}
	}()
	options.PerCallPolicies = append(slices.Clone(options.PerCallPolicies), uploadFailurePolicy{stop: stop})
	if compress {
		go func(input io.Reader) {
			defer close(done)
			gw := gzip.NewWriter(pw)
			_, copyErr := io.Copy(gw, input)
			_ = pw.CloseWithError(errors.Join(copyErr, gw.Close()))
		}(stream)
		stream = pr
	}

	switch container.UploadMethod {
	case ingestoptions.UploadMethodStorage:
		return u.uploadUsingBlobAPI(ctx, blobPath, stream, options)
	case ingestoptions.UploadMethodLake:
		return u.uploadUsingDataLakeAPI(ctx, blobPath, stream, options)
	default:
		return ingestoptions.NewIngestClientError(
			fmt.Sprintf("unsupported upload method: %v", container.UploadMethod), nil, true,
		)
	}
}
