// Package filesystem provides a client with the ability to import data into Kusto via a variety of fileystems
// such as local storage or blobstore.
package queued

import (
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingest/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingest/internal/utils"

	"github.com/Azure/azure-kusto-go/azkustodata/errors"
	"github.com/Azure/azure-kusto-go/azkustoingest/internal/gzip"
	"github.com/Azure/azure-kusto-go/azkustoingest/internal/properties"
	"github.com/Azure/azure-kusto-go/azkustoingest/internal/resources"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azqueue"
	"github.com/google/uuid"
)

const (
	_1MiB = 1024 * 1024

	// The numbers below are magic numbers. They were derived from doing Azure to Azure tests of azcopy for various file sizes
	// to prove that changes weren't going to make azcopy slower. It was found that multiplying azcopy's concurrency by 10x (to 50)
	// made a 5x improvement in speed. We don't have any numbers from the service side to give us numbers we should use, so this
	// is our best guess from observation. DO NOT CHANGE UNLESS YOU KNOW BETTER.

	BlockSize             = 8 * _1MiB
	Concurrency           = 50
	StorageMaxRetryPolicy = 3
)

// Queued provides methods for taking data from various sources and ingesting it into Kusto using queued ingestion.
type Queued interface {
	io.Closer
	UploadLocalToBlob(ctx context.Context, from string, props properties.All) (blobURL string, size int64, err error)
	UploadReaderToBlob(ctx context.Context, reader io.Reader, props properties.All) (blobURL string, size int64, err error)
	IngestBlob(ctx context.Context, from string, fileSize int64, props properties.All) error
}

// uploadStream provides a type that mimics `azblob.UploadStream` to allow fakes for testing.
type uploadStream func(context.Context, io.Reader, *azblob.Client, string, string, *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error)

// uploadBlob provides a type that mimics `azblob.UploadFile` to allow fakes for test
type uploadBlob func(context.Context, *os.File, *azblob.Client, string, string, *azblob.UploadFileOptions) (azblob.UploadFileResponse, error)

// Ingestion provides methods for taking data from a filesystem of some type and ingesting it into Kusto.
// This object is scoped for a single database and table.
type Ingestion struct {
	http  *http.Client
	db    string
	table string
	mgr   resources.ResourcesManager

	uploadStream uploadStream
	uploadBlob   uploadBlob

	bufferSize   int
	maxBuffers   int
	gzipProvider gzip.Provider

	applicationForTracing   string
	clientVersionForTracing string
}

// Option is an optional argument to New().
type Option func(s *Ingestion)

// WithStaticBuffer sets a static buffer with a buffer size and max amount of buffers for uploading blobs to kusto.
func WithStaticBuffer(bufferSize int, maxBuffers int) Option {
	return func(s *Ingestion) {
		s.bufferSize = bufferSize
		s.maxBuffers = maxBuffers
	}
}

// WithGzipProvider selects the gzip provider for uploads.
func WithGzipProvider(provider gzip.Provider) Option {
	return func(s *Ingestion) {
		s.gzipProvider = provider
	}
}

// New is the constructor for Ingestion.
func New(db, table string, mgr *resources.Manager, http *http.Client, applicationForTracing string, clientVersionForTracing string, options ...Option) (*Ingestion, error) {
	i := &Ingestion{
		db:    db,
		table: table,
		mgr:   mgr,
		http:  http,
		uploadStream: func(ctx context.Context, reader io.Reader, client *azblob.Client, container, blob string,
			options *azblob.UploadStreamOptions) (azblob.UploadStreamResponse, error) {
			return client.UploadStream(ctx, container, blob, reader, options)
		},
		uploadBlob: func(ctx context.Context, file *os.File, client *azblob.Client, container, blob string,
			options *azblob.UploadFileOptions) (azblob.UploadFileResponse, error) {
			return client.UploadFile(ctx, container, blob, file, options)
		},
		applicationForTracing:   applicationForTracing,
		clientVersionForTracing: clientVersionForTracing,
	}

	for _, opt := range options {
		opt(i)
	}

	return i, nil
}

// UploadLocalToBlob uploads a local file to blob storage and returns the blob URL and size.
func (i *Ingestion) UploadLocalToBlob(ctx context.Context, from string, props properties.All) (string, int64, error) {
	containers, err := i.mgr.GetRankedStorageContainers()
	if err != nil {
		return "", 0, err
	}

	if len(containers) == 0 {
		return "", 0, errors.ES(
			errors.OpFileIngest,
			errors.KBlobstore,
			"no IngestBlob Storage container resources are defined, there is no container to upload to",
		).SetNoRetry()
	}

	queues, err := i.mgr.GetRankedStorageQueues()
	if err != nil {
		return "", 0, err
	}

	// We want to check the queue size here so we don't upload a file and then find we don't have a Kusto queue to stick
	// it in. If we don't have a container, that is handled by containerQueue().
	if len(queues) == 0 {
		return "", 0, errors.ES(errors.OpFileIngest, errors.KBlobstore, "no Kusto queue resources are defined, there is no queue to upload to").SetNoRetry()
	}

	// Go over all the containers and try to upload the file to each one. If we succeed, we are done.
	var lastErr error
	for attempts, containerUri := range containers {
		if attempts >= StorageMaxRetryPolicy {
			return "", 0, errors.E(errors.OpFileIngest, errors.KBlobstore, fmt.Errorf("max retry policy reached: %w", redactError(lastErr))).SetNoRetry()
		}

		client, containerName, err := i.upstreamContainer(containerUri)
		if err != nil {
			lastErr = err
			i.mgr.ReportStorageResourceResult(containerUri.Account(), false)
			continue
		}

		blobURL, size, err := i.localToBlob(ctx, from, client, containerName, &props)
		if err == nil {
			i.mgr.ReportStorageResourceResult(containerUri.Account(), true)
			return blobURL, size, nil
		}

		// check if the error is retryable
		if errors.Retry(err) {
			lastErr = err
			i.mgr.ReportStorageResourceResult(containerUri.Account(), false)
			continue
		} else {
			return "", 0, err
		}
	}

	return "", 0, errors.E(errors.OpFileIngest, errors.KBlobstore, fmt.Errorf("could not upload file to any container: %w", redactError(lastErr)))
}

// UploadReaderToBlob uploads a file via an io.Reader and returns the blob URL and size.
func (i *Ingestion) UploadReaderToBlob(ctx context.Context, reader io.Reader, props properties.All) (string, int64, error) {
	containers, err := i.mgr.GetRankedStorageContainers()
	if err != nil {
		return "", 0, err
	}

	if len(containers) == 0 {
		return "", 0, errors.ES(
			errors.OpFileIngest,
			errors.KBlobstore,
			"no IngestBlob Storage container resources are defined, there is no container to upload to",
		).SetNoRetry()
	}

	queues, err := i.mgr.GetRankedStorageQueues()
	if err != nil {
		return "", 0, err
	}

	// We want to check the queue size here so so we don't upload a file and then find we don't have a Kusto queue to stick
	// it in. If we don't have a container, that is handled by containerQueue().
	if len(queues) == 0 {
		return "", 0, errors.ES(errors.OpFileIngest, errors.KBlobstore, "no Kusto queue resources are defined, there is no queue to upload to").SetNoRetry()
	}

	compression := EffectiveCompressionType(&props, props.Source.OriginalSource)
	shouldCompress := ShouldCompress(&props, compression)
	blobName := GenBlobName(i.db, i.table, nower(), filepath.Base(uuid.New().String()), filepath.Base(props.Source.OriginalSource), compression, shouldCompress, props.Ingestion.Additional.Format.String())
	seeker, isSeekable := reader.(io.Seeker)
	if isSeekable {
		// Some sources implement io.Seeker but can't seek, such as an *os.File backed by a pipe.
		_, err := seeker.Seek(0, io.SeekCurrent)
		isSeekable = err == nil
	}

	size := int64(0)

	// Go over all the containers and try to upload the file to each one. If we succeed, we are done.
	var lastErr error
	for attempts, containerUri := range containers {
		if attempts >= StorageMaxRetryPolicy {
			return "", 0, errors.E(errors.OpFileIngest, errors.KBlobstore, fmt.Errorf("max retry policy reached: %w", redactError(lastErr))).SetNoRetry()
		}

		client, containerName, err := i.upstreamContainer(containerUri)
		if err != nil {
			lastErr = err
			i.mgr.ReportStorageResourceResult(containerUri.Account(), false)
			continue
		}

		// Created only once an upload is going to consume it, as its producer blocks until then.
		currentReader := reader
		if shouldCompress {
			currentReader = gzip.Compress(currentReader, i.gzipProvider)
		}

		srcErr, err := i.uploadSource(ctx, currentReader, client, containerName, blobName)
		if err != nil {
			lastErr = err
			gz, compressed := currentReader.(*gzip.Streamer)
			if compressed {
				// Release the producer, which would otherwise stay blocked on the unread stream.
				_ = gz.Close()
			}
			if srcErr != nil {
				return "", 0, sourceReadError(srcErr)
			}
			i.mgr.ReportStorageResourceResult(containerUri.Account(), false)
			if !isSeekable {
				return "", 0, errors.E(errors.OpFileIngest, errors.KLocalFileSystem, fmt.Errorf("reader does not support seeking, cannot retry: %w", redactError(err)))
			}
			if attempts+1 >= len(containers) || attempts+1 >= StorageMaxRetryPolicy {
				continue // This was the last attempt, so the source is not needed again.
			}
			if compressed {
				// The source can't be rewound while the producer may still be reading it.
				if waitErr := waitForProducer(ctx, gz); waitErr != nil {
					return "", 0, errors.E(errors.OpFileIngest, errors.KLocalFileSystem, fmt.Errorf("could not wait for the reader to be released: %w (upload error: %w)", waitErr, redactError(lastErr))).SetNoRetry()
				}
			}
			if _, err := seeker.Seek(0, io.SeekStart); err != nil {
				return "", 0, errors.E(errors.OpFileIngest, errors.KLocalFileSystem, fmt.Errorf("could not seek the reader to the start: %w (upload error: %w)", err, redactError(lastErr)))
			}
			continue
		}

		i.mgr.ReportStorageResourceResult(containerUri.Account(), true)
		if gz, ok := currentReader.(*gzip.Streamer); ok {
			size = gz.InputSize()
		}
		return fullUrl(client, containerName, blobName), size, nil
	}

	return "", 0, errors.E(errors.OpFileIngest, errors.KBlobstore, fmt.Errorf("problem uploading to IngestBlob Storage: %w", redactError(lastErr)))
}

// IngestBlob ingests a file from Azure Blob Storage into Kusto.
func (i *Ingestion) IngestBlob(ctx context.Context, from string, fileSize int64, props properties.All) error {
	// To learn more about ingestion properties, go to:
	// https://docs.microsoft.com/en-us/azure/kusto/management/data-ingestion/#ingestion-properties
	// To learn more about ingestion methods go to:
	// https://docs.microsoft.com/en-us/azure/data-explorer/ingest-data-overview#ingestion-methods

	props.Ingestion.BlobPath = from
	if fileSize != 0 {
		props.Ingestion.RawDataSize = fileSize
	}

	props.Ingestion.RetainBlobOnSuccess = !props.Source.DeleteLocalSource
	props.Ingestion.ApplicationForTracing = i.applicationForTracing
	props.Ingestion.ClientVersionForTracing = i.clientVersionForTracing

	err := CompleteFormatFromFileName(&props, from)
	if err != nil {
		return err
	}

	j, err := props.Ingestion.MarshalJSONString()
	if err != nil {
		return errors.ES(errors.OpFileIngest, errors.KInternal, "could not marshal the ingestion blob info: %s", err).SetNoRetry()
	}

	queueResources, err := i.mgr.GetRankedStorageQueues()
	if err != nil {
		return err
	}

	// Go over all the queues and try to upload the file to each one. If we succeed, we are done.
	for attempts, queueUri := range queueResources {
		if attempts >= StorageMaxRetryPolicy {
			return errors.ES(errors.OpFileIngest, errors.KBlobstore, "max retry policy reached").SetNoRetry()
		}
		queue, err := i.upstreamQueue(queueUri)
		if err != nil {
			i.mgr.ReportStorageResourceResult(queueUri.Account(), false)
			continue
		}

		if _, err := queue.EnqueueMessage(ctx, j, nil); err != nil {
			i.mgr.ReportStorageResourceResult(queueUri.Account(), false)
			continue
		} else {
			i.mgr.ReportStorageResourceResult(queueUri.Account(), true)
			return props.ApplyDeleteLocalSourceOption()
		}
	}

	return errors.ES(errors.OpFileIngest, errors.KBlobstore, "could not upload file to any queue")
}

func CompleteFormatFromFileName(props *properties.All, from string) error {
	// If they did not tell us how the file was encoded, try to discover it from the file extension.
	if props.Ingestion.Additional.Format != properties.DFUnknown {
		return nil
	}

	et := properties.DataFormatDiscovery(from)
	if et == properties.DFUnknown {
		// If we can't figure out the file type, default to CSV.
		et = properties.CSV
	}
	props.Ingestion.Additional.Format = et

	return nil
}

func (i *Ingestion) upstreamContainer(resourceUri *resources.URI) (*azblob.Client, string, error) {
	storageUrl := resourceUri.URL()
	serviceURL := fmt.Sprintf("%s://%s?%s", storageUrl.Scheme, storageUrl.Host, resourceUri.SAS().Encode())

	client, err := azblob.NewClientWithNoCredential(serviceURL, &azblob.ClientOptions{
		ClientOptions: azcore.ClientOptions{
			Transport: i.http,
		},
	})

	if err != nil {
		return nil, "", errors.E(errors.OpFileIngest, errors.KBlobstore, err)
	}

	return client, resourceUri.ObjectName(), nil
}

func (i *Ingestion) upstreamQueue(resourceUri *resources.URI) (*azqueue.QueueClient, error) {
	queueUrl := resourceUri.URL()
	serviceUrl := fmt.Sprintf("%s://%s?%s", queueUrl.Scheme, queueUrl.Host, resourceUri.SAS().Encode())

	service, err := azqueue.NewServiceClientWithNoCredential(serviceUrl, &azqueue.ClientOptions{
		ClientOptions: azcore.ClientOptions{
			Transport: i.http,
		},
	})
	if err != nil {
		return nil, errors.E(errors.OpFileIngest, errors.KBlobstore, err)
	}

	return service.NewQueueClient(resourceUri.ObjectName()), nil
}

var nower = time.Now

// localToBlob copies from a local to an Azure Blobstore blob. It returns the URL of the Blob, the local file info and an
// error if there was one.
func (i *Ingestion) localToBlob(ctx context.Context, from string, client *azblob.Client, container string, props *properties.All) (string, int64, error) {
	compression := EffectiveCompressionType(props, from)
	shouldCompress := ShouldCompress(props, compression)
	blobName := GenBlobName(i.db, i.table, nower(), filepath.Base(uuid.New().String()), filepath.Base(from), compression, shouldCompress, props.Ingestion.Additional.Format.String())

	file, err := os.Open(from)
	if err != nil {
		return "", 0, errors.ES(
			errors.OpFileIngest,
			errors.KLocalFileSystem,
			"problem retrieving source file %q: %s", from, err,
		).SetNoRetry()
	}

	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return "", 0, errors.ES(
			errors.OpFileIngest,
			errors.KLocalFileSystem,
			"could not Stat the file(%s): %s", from, err,
		).SetNoRetry()
	}

	if shouldCompress {
		gstream := gzip.New(i.gzipProvider)
		gstream.Reset(file)
		defer gstream.Close()

		srcErr, err := i.uploadSource(ctx, gstream, client, container, blobName)
		if srcErr != nil {
			return "", 0, sourceReadError(srcErr)
		}
		if err != nil {
			return "", 0, errors.E(errors.OpFileIngest, errors.KBlobstore, fmt.Errorf("problem uploading to IngestBlob Storage: %w", redactError(err)))
		}
		return fullUrl(client, container, blobName), gstream.InputSize(), nil
	}

	// The high-level API UploadFileToBlockBlob function uploads blocks in parallel for optimal performance, and can handle large files as well.
	// This function calls StageBlock/CommitBlockList for files larger 256 MBs, and calls Upload for any file smaller
	_, err = i.uploadBlob(
		ctx,
		file,
		client,
		container,
		blobName,
		&azblob.UploadFileOptions{
			BlockSize:   BlockSize,
			Concurrency: Concurrency,
		},
	)

	if err != nil {
		return "", 0, errors.E(errors.OpFileIngest, errors.KBlobstore, fmt.Errorf("problem uploading to IngestBlob Storage: %w", redactError(err)))
	}

	return fullUrl(client, container, blobName), stat.Size(), nil
}

// redactedError strips query strings (such as SAS tokens) from *url.Error values in Error()
// while preserving the original error chain via Unwrap().
type redactedError struct {
	err error
}

func redactError(err error) error {
	if err == nil {
		return nil
	}
	return redactedError{err: err}
}

func (r redactedError) Error() string {
	msg := r.err.Error()
	var urlErr *url.Error
	if !stderrors.As(r.err, &urlErr) || urlErr.URL == "" {
		return msg
	}
	u, parseErr := url.Parse(urlErr.URL)
	if parseErr != nil || u.RawQuery == "" {
		return msg
	}
	redacted := *u
	redacted.RawQuery = ""
	return strings.ReplaceAll(msg, urlErr.URL, redacted.String())
}

func (r redactedError) Unwrap() error {
	return r.err
}

// sourceReadError reports a failure of the data source. It is not a storage failure, so it is not retried.
func sourceReadError(srcErr error) error {
	return errors.E(errors.OpFileIngest, errors.KLocalFileSystem, fmt.Errorf("could not read the source: %w", srcErr)).SetNoRetry()
}

// sourceErrReader records the error that ended the reader, other than io.EOF.
type sourceErrReader struct {
	io.Reader
	err error
}

func (r *sourceErrReader) Read(b []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	n, err := r.Reader.Read(b)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

// uploadSource uploads the reader to a blob. If reading failed, srcErr is that error and err is not nil: azblob takes
// any error that wraps io.EOF as the end of the stream, and would report a partial upload as successful.
func (i *Ingestion) uploadSource(ctx context.Context, reader io.Reader, client *azblob.Client, container, blob string) (srcErr, err error) {
	src := &sourceErrReader{Reader: reader}
	_, err = i.uploadStream(ctx, src, client, container, blob, &azblob.UploadStreamOptions{BlockSize: int64(i.bufferSize), Concurrency: i.maxBuffers})
	if err == nil {
		err = src.err
	}
	return src.err, err
}

// producerStopTimeout bounds the wait for a gzip producer that is blocked in the source's Read, which can't be interrupted.
const producerStopTimeout = 10 * time.Second

// waitForProducer waits for the producer of a closed streamer to stop using the source.
func waitForProducer(ctx context.Context, gz *gzip.Streamer) error {
	ctx, cancel := context.WithTimeout(ctx, producerStopTimeout)
	defer cancel()
	return gz.Wait(ctx)
}

func GenBlobName(databaseName string, tableName string, time time.Time, guid string, fileName string, compressionFileExtension ingestoptions.CompressionType, shouldCompress bool, dataFormat string) string {
	extension := "gz"
	if !shouldCompress {
		extension = dataFormat
		if compressionTypeExt, ok := compressionFileExtension.ToFileExtension(); ok {
			extension = compressionTypeExt
		}
	}

	fileName = stripCompressionSuffix(fileName)
	blobName := fmt.Sprintf("%s_%s_%s_%s_%s.%s", databaseName, tableName, time, guid, fileName, extension)

	return blobName
}

// stripCompressionSuffix removes a known compression extension (.gz, .zip) from a filename
// to prevent double-extensions like "file.json.gz.gz" when GenBlobName appends the extension.
func stripCompressionSuffix(fileName string) string {
	lower := strings.ToLower(fileName)
	for _, suffix := range []string{".gz", ".zip"} {
		if strings.HasSuffix(lower, suffix) {
			return fileName[:len(fileName)-len(suffix)]
		}
	}
	return fileName
}

// EffectiveCompressionType returns the user-configured compression type if set,
// otherwise falls back to file-extension discovery.
func EffectiveCompressionType(props *properties.All, sourcePath string) ingestoptions.CompressionType {
	if props.Source.CompressionType != ingestoptions.CTUnknown {
		return props.Source.CompressionType
	}

	return utils.CompressionDiscovery(sourcePath)
}

// Do not compress if user specified in DontCompress or CompressionType,
// if the file extension shows compression, or if the format is binary.
func ShouldCompress(props *properties.All, compressionFileExtension ingestoptions.CompressionType) bool {
	if props.Source.DontCompress {
		return false
	}

	if props.Source.CompressionType != ingestoptions.CTUnknown {
		if props.Source.CompressionType != ingestoptions.CTNone {
			return false
		}
	} else {
		if compressionFileExtension != ingestoptions.CTUnknown && compressionFileExtension != ingestoptions.CTNone {
			return false
		}
	}

	return props.Ingestion.Additional.Format.ShouldCompress()
}

// This allows mocking the stat func later on
var statFunc = os.Stat

// IsLocalPath detects whether a path points to a file system accessiable file
// If this file requires another protocol http protocol it will return false
// If the file requires another protocol(ftp, https, etc) it will return an error
func IsLocalPath(s string) (bool, error) {
	u, err := url.Parse(s)
	if err == nil {
		switch u.Scheme {
		// With this we know it SHOULD be a blobstore path.  It might not be, but I think that is a fine assumption to make.
		case "http", "https":
			return false, nil
		}
	}

	// By this point, we know its not blobstore, so it needs to be something that gets resolved to a file.
	// So we are going to Stat() the file and see if it exists and is not a directory.
	// In your tests, this would fail "file://" which we don't support.  Also, because of this method, your tests
	// are going to be broken.   Again, fileystems, blah....
	stat, err := statFunc(s)
	if err != nil {
		return false, fmt.Errorf("It is not a valid local file path (could not stat file) and not a valid blob path")
	}

	if stat.IsDir() {
		return false, fmt.Errorf("path is a local directory and not a valid file")
	}

	return true, nil
}

func fullUrl(client *azblob.Client, container string, blob string) string {
	parseURL, err := azblob.ParseURL(client.URL())
	if err != nil {
		return ""
	}
	parseURL.ContainerName = container
	parseURL.BlobName = blob

	return parseURL.String()
}

func (i *Ingestion) Close() error {
	i.mgr.Close()
	return nil
}
