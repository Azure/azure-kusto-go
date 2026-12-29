// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/validation"
)

// DataFormat identifies the source encoding.
type DataFormat = ingestoptions.DataFormat

const (
	DFUnknown  = ingestoptions.FormatUnknown
	AVRO       = ingestoptions.FormatAvro
	ApacheAVRO = ingestoptions.FormatApacheAvro
	CSV        = ingestoptions.FormatCSV
	JSON       = ingestoptions.FormatJSON
	MultiJSON  = ingestoptions.FormatMultiJSON
	ORC        = ingestoptions.FormatORC
	Parquet    = ingestoptions.FormatParquet
	PSV        = ingestoptions.FormatPSV
	Raw        = ingestoptions.FormatRAW
	SCSV       = ingestoptions.FormatSCSV
	SOHSV      = ingestoptions.FormatSOHSV
	SStream    = ingestoptions.FormatSStream
	TSV        = ingestoptions.FormatTSV
	TSVE       = ingestoptions.FormatTSVE
	TXT        = ingestoptions.FormatTXT
	W3CLogFile = ingestoptions.FormatW3CLOGFILE
	SingleJSON = ingestoptions.FormatSingleJSON
)

type ingestionDefaults struct {
	database string
	table    string
}

type fileConfig struct {
	ingestionDefaults
	props        ingestoptions.IngestRequestProperties
	compression  *ingestoptions.CompressionType
	dontCompress bool
	deleteSource bool
	leaveOpen    bool
	sourceID     *uuid.UUID
	rawDataSize  int64
}

// FileOption configures one FromFile, FromReader, or IngestBlobs request.
// Options are applied in order; later values override earlier ones.
type FileOption func(*fileConfig) error

// Database overrides the client's default database for one request.
func Database(name string) FileOption {
	return func(c *fileConfig) error { c.database = name; return nil }
}

// Table overrides the client's default table for one request.
func Table(name string) FileOption {
	return func(c *fileConfig) error { c.table = name; return nil }
}

// FileFormat sets the source encoding, overriding filename inference.
func FileFormat(format DataFormat) FileOption {
	return func(c *fileConfig) error { c.props.Format = format; return nil }
}

// RequestProperties supplies the complete set of V2 request properties.
// The SDK does not modify the supplied properties. Do not mutate them while in use.
func RequestProperties(props *ingestoptions.IngestRequestProperties) FileOption {
	return func(c *fileConfig) error {
		if props != nil {
			c.props = *props
		}
		return nil
	}
}

// IngestionMappingRef selects a named mapping and sets the source format.
func IngestionMappingRef(name string, format DataFormat) FileOption {
	return func(c *fileConfig) error {
		c.props.IngestionMappingRef = name
		c.props.Format = format
		return nil
	}
}

// IngestionMapping supplies inline ColumnMapping values or their JSON encoding
// (columnName, columnType, properties). Direct streaming rejects inline mappings.
func IngestionMapping(mapping interface{}, format DataFormat) FileOption {
	return func(c *fileConfig) error {
		var data []byte
		switch value := mapping.(type) {
		case string:
			data = []byte(value)
		case []byte:
			data = value
		default:
			var err error
			data, err = json.Marshal(mapping)
			if err != nil {
				return ingestoptions.NewIngestClientError("cannot encode ingestion mapping", err, true)
			}
		}
		var columns []ingestoptions.ColumnMapping
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&columns); err != nil {
			return ingestoptions.NewIngestClientError("ingestion mapping must be a JSON column array", err, true)
		}
		if err := decoder.Decode(new(interface{})); err != io.EOF {
			return ingestoptions.NewIngestClientError("ingestion mapping must contain a single JSON column array", err, true)
		}
		if len(columns) == 0 {
			return ingestoptions.NewIngestClientError("ingestion mapping cannot be empty", nil, true)
		}
		for _, column := range columns {
			if strings.TrimSpace(column.Name) == "" {
				return ingestoptions.NewIngestClientError("ingestion mapping requires columnName for every column", nil, true)
			}
		}
		c.props.IngestionMapping = columns
		c.props.Format = format
		return nil
	}
}

// FlushImmediately requests queued ingestion without the normal batching wait.
// It does not wait for ingestion completion.
func FlushImmediately() FileOption {
	return func(c *fileConfig) error { c.props.SkipBatching = true; return nil }
}

// IgnoreFirstRecord skips the first input record where supported by the service.
func IgnoreFirstRecord() FileOption {
	return func(c *fileConfig) error { c.props.IgnoreFirstRecord = true; return nil }
}

// Tags attaches extent tags. Include "ingest-by:" explicitly for deduplication tags.
func Tags(tags []string) FileOption {
	// Preserve an explicit Tags(nil) call for direct-streaming validation.
	if tags == nil {
		tags = []string{}
	}
	return func(c *fileConfig) error { c.props.Tags = tags; return nil }
}

// IfNotExists checks ingest-by tags using a JSON string array, such as ["tag1"],
// matching the azkustoingest input convention. It does not attach tags.
func IfNotExists(tagsJSON string) FileOption {
	return func(c *fileConfig) error {
		var tags []*string
		if err := json.Unmarshal([]byte(tagsJSON), &tags); err != nil || tags == nil {
			return ingestoptions.NewIngestClientError(`IfNotExists requires a JSON string array, for example ["tag1"]`, err, true)
		}
		values := make([]string, len(tags))
		for i, tag := range tags {
			if tag == nil {
				return ingestoptions.NewIngestClientError("IfNotExists tags cannot be null", nil, true)
			}
			values[i] = *tag
		}
		c.props.IfNotExists = values
		return nil
	}
}

// IgnoreSizeLimit forwards the corresponding ingestion property to DM.
// The SDK itself imposes no queued-upload size cap.
func IgnoreSizeLimit() FileOption {
	return func(c *fileConfig) error { c.props.IgnoreSizeLimit = true; return nil }
}

// SetCreationTime overrides the extent creation time used by retention policies.
func SetCreationTime(value time.Time) FileOption {
	return func(c *fileConfig) error {
		c.props.CreationTime = value.UTC().Format(time.RFC3339Nano)
		return nil
	}
}

// EnableTracking requests V2 queued operation tracking, not background polling.
func EnableTracking() FileOption {
	return func(c *fileConfig) error { c.props.EnableTracking = true; return nil }
}

// CompressionType declares existing source compression; it does not compress data.
// Explicit values, including CompressionNone, override filename inference.
func CompressionType(compression ingestoptions.CompressionType) FileOption {
	return func(c *fileConfig) error { c.compression = &compression; return nil }
}

// DontCompress disables automatic compression without changing declared compression.
func DontCompress() FileOption {
	return func(c *fileConfig) error { c.dontCompress = true; return nil }
}

// DeleteSource deletes a local source file after a successful ingestion request.
// It is supported only by FromFile with local paths, in all ingestion modes.
// Queued requests do not wait for ingestion completion before deleting the file.
func DeleteSource() FileOption {
	return func(c *fileConfig) error { c.deleteSource = true; return nil }
}

// WithLeaveOpen controls reader ownership for FromReader. The default is true.
// Set false to allow closing on cancellation or upload failure to unblock active
// reads, as well as when ingestion finishes.
func WithLeaveOpen(leaveOpen bool) FileOption {
	return func(c *fileConfig) error { c.leaveOpen = leaveOpen; return nil }
}

// WithSourceID supplies a correlation UUID, not a deduplication guarantee.
func WithSourceID(id uuid.UUID) FileOption {
	return func(c *fileConfig) error { c.sourceID = &id; return nil }
}

// RawDataSize supplies the physical byte size of an existing blob for routing.
// It does not override the measured size of a local file or reader.
func RawDataSize(size int64) FileOption {
	return func(c *fileConfig) error {
		if size < 0 {
			return ingestoptions.NewIngestClientError("blob size cannot be negative", nil, true)
		}
		c.rawDataSize = size
		return nil
	}
}

func (d ingestionDefaults) request(options []FileOption) (fileConfig, error) {
	c := fileConfig{ingestionDefaults: d, leaveOpen: true}
	for _, option := range options {
		if option == nil {
			return c, ingestoptions.NewIngestClientError("file option cannot be nil", nil, true)
		}
		if err := option(&c); err != nil {
			return c, err
		}
	}
	return c, nil
}

type ingestSourceFunc func(context.Context, string, string, ingestoptions.IngestionSource, *ingestoptions.IngestRequestProperties) (*ingestoptions.ExtendedIngestResponse, error)

func (d ingestionDefaults) fromFile(ctx context.Context, path string, options []FileOption, ingest ingestSourceFunc) (*ingestoptions.ExtendedIngestResponse, error) {
	c, err := d.request(options)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(path) == "" {
		return nil, ingestoptions.NewIngestClientError("file path cannot be empty", nil, true)
	}
	if strings.Contains(path, "://") {
		if c.deleteSource {
			return nil, ingestoptions.NewIngestClientError("DeleteSource cannot be used with blob URIs", nil, true)
		}
		u, err := url.Parse(path)
		if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
			return nil, ingestoptions.NewIngestClientError("source must be a local path or HTTP(S) blob URI", err, true)
		}
		var opts []ingestoptions.BlobSourceOption
		if c.compression != nil {
			opts = append(opts, ingestoptions.WithBlobCompression(*c.compression))
		}
		if c.sourceID != nil {
			opts = append(opts, ingestoptions.WithBlobSourceID(*c.sourceID))
		}
		source, err := ingestoptions.NewBlobSource(path, c.props.Format, opts...)
		if err != nil {
			return nil, err
		}
		source.BlobExactSize = c.rawDataSize
		return ingest(ctx, c.database, c.table, source, &c.props)
	}
	var opts []ingestoptions.FileSourceOption
	if c.compression != nil {
		opts = append(opts, ingestoptions.WithFileCompression(*c.compression))
	}
	if c.dontCompress {
		opts = append(opts, ingestoptions.DontCompress())
	}
	if c.sourceID != nil {
		opts = append(opts, ingestoptions.WithFileSourceID(*c.sourceID))
	}
	source := ingestoptions.NewFileSource(path, c.props.Format, opts...)
	response, err := ingest(ctx, c.database, c.table, source, &c.props)
	if err != nil || !c.deleteSource {
		return response, err
	}
	if err := source.Close(); err != nil {
		return response, ingestoptions.NewIngestClientError(
			fmt.Sprintf("ingestion request succeeded, but closing source file %q failed; do not resubmit ingestion", path), err, true,
		)
	}
	if err := os.Remove(path); err != nil {
		return response, ingestoptions.NewIngestClientError(
			fmt.Sprintf("ingestion request succeeded, but deleting source file %q failed; do not resubmit ingestion", path), err, true,
		)
	}
	return response, nil
}

type readSeekCloser struct{ io.ReadSeeker }

func (readSeekCloser) Close() error { return nil }

func (d ingestionDefaults) fromReader(ctx context.Context, reader io.Reader, options []FileOption, ingest ingestSourceFunc) (*ingestoptions.ExtendedIngestResponse, error) {
	c, err := d.request(options)
	if err != nil {
		return nil, err
	}
	if c.deleteSource {
		return nil, ingestoptions.NewIngestClientError("DeleteSource cannot be used with FromReader", nil, true)
	}
	if validation.IsNil(reader) {
		return nil, ingestoptions.NewIngestClientError("reader cannot be nil", nil, true)
	}
	stream, ok := reader.(io.ReadCloser)
	if !ok {
		if seeker, ok := reader.(io.ReadSeeker); ok {
			stream = readSeekCloser{seeker}
		} else {
			stream = io.NopCloser(reader)
		}
	}
	if !c.leaveOpen {
		var cleanup func()
		stream, cleanup = newCancelableSourceReader(ctx, stream)
		defer cleanup()
	}
	opts := []ingestoptions.StreamSourceOption{ingestoptions.WithLeaveOpen(c.leaveOpen)}
	if c.compression != nil {
		opts = append(opts, ingestoptions.WithStreamCompression(*c.compression))
	}
	if c.dontCompress {
		opts = append(opts, ingestoptions.DontCompress())
	}
	if c.sourceID != nil {
		opts = append(opts, ingestoptions.WithStreamSourceID(*c.sourceID))
	}
	return ingest(ctx, c.database, c.table, ingestoptions.NewStreamSource(stream, c.props.Format, opts...), &c.props)
}

// FromFile ingests a local file or an existing HTTP(S) blob URI.
func (c *QueuedIngestClient) FromFile(ctx context.Context, path string, options ...FileOption) (*ingestoptions.ExtendedIngestResponse, error) {
	return c.defaults.fromFile(ctx, path, options, c.ingestSource)
}

// FromReader ingests a caller-owned reader. WithLeaveOpen(false) transfers closing responsibility.
func (c *QueuedIngestClient) FromReader(ctx context.Context, reader io.Reader, options ...FileOption) (*ingestoptions.ExtendedIngestResponse, error) {
	return c.defaults.fromReader(ctx, reader, options, c.ingestSource)
}

// FromFile streams a local file or an existing HTTP(S) blob URI.
func (c *StreamingIngestClient) FromFile(ctx context.Context, path string, options ...FileOption) (*ingestoptions.ExtendedIngestResponse, error) {
	return c.defaults.fromFile(ctx, path, options, c.ingestSource)
}

// FromReader streams a caller-owned reader. WithLeaveOpen(false) transfers closing responsibility.
func (c *StreamingIngestClient) FromReader(ctx context.Context, reader io.Reader, options ...FileOption) (*ingestoptions.ExtendedIngestResponse, error) {
	return c.defaults.fromReader(ctx, reader, options, c.ingestSource)
}

// FromFile ingests a local file or blob URI using managed streaming and queued fallback.
func (c *ManagedStreamingIngestClient) FromFile(ctx context.Context, path string, options ...FileOption) (*ingestoptions.ExtendedIngestResponse, error) {
	return c.defaults.fromFile(ctx, path, options, c.ingestSource)
}

// FromReader ingests a reader using managed streaming and queued fallback.
// Readers remain caller-owned unless WithLeaveOpen(false) is supplied.
func (c *ManagedStreamingIngestClient) FromReader(ctx context.Context, reader io.Reader, options ...FileOption) (*ingestoptions.ExtendedIngestResponse, error) {
	return c.defaults.fromReader(ctx, reader, options, c.ingestSource)
}

// IngestBlobs submits existing blobs using the same destination and property options.
// Format, compression, size, and source IDs may also be supplied on each BlobSource.
func (c *QueuedIngestClient) IngestBlobs(ctx context.Context, sources []*ingestoptions.BlobSource, options ...FileOption) (*ingestoptions.ExtendedIngestResponse, error) {
	request, err := c.defaults.request(options)
	if err != nil {
		return nil, err
	}
	if request.deleteSource {
		return nil, ingestoptions.NewIngestClientError("DeleteSource cannot be used with IngestBlobs", nil, true)
	}
	if request.compression != nil || request.dontCompress || request.sourceID != nil || request.rawDataSize != 0 || !request.leaveOpen {
		return nil, ingestoptions.NewIngestClientError("source options for IngestBlobs must be set on each BlobSource", nil, true)
	}
	return c.ingestBlobs(ctx, request.database, request.table, sources, &request.props)
}

func validateDestination(database, table string) error {
	if strings.TrimSpace(database) == "" || strings.TrimSpace(table) == "" {
		return ingestoptions.NewIngestClientError(fmt.Sprintf("database and table are required; set client defaults or Database/Table options (database=%q, table=%q)", database, table), nil, true)
	}
	return nil
}
