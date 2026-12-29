// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package ingestoptions

import (
	"encoding/json"
	"fmt"
	"strings"
)

// IngestRequestProperties contains properties for an ingestion request.
type IngestRequestProperties struct {
	// Format is the data format.
	Format DataFormat
	// IngestionMappingRef is a reference to a pre-defined ingestion mapping.
	IngestionMappingRef string
	// IngestionMapping is an inline ingestion mapping definition.
	IngestionMapping []ColumnMapping
	// EnableTracking enables operation status tracking.
	EnableTracking bool
	// IgnoreFirstRecord indicates whether the first record should be ignored (header row).
	IgnoreFirstRecord bool
	// IgnoreLastRecordIfInvalid indicates whether the last record should be ignored if invalid.
	IgnoreLastRecordIfInvalid bool
	// Tags are extent tags, including explicit "ingest-by:" tags for deduplication.
	Tags []string
	// DropByTags are tags used for extent drop-by operations.
	DropByTags []string
	// IfNotExists lists ingest-by tags checked to prevent duplicate ingestion.
	// It is sent to DM as ingestIfNotExists.
	IfNotExists []string
	// ValidationPolicy specifies the validation policy for the ingestion.
	ValidationPolicy *ValidationPolicy
	// CreationTime sets the creation time for the ingested data extents.
	CreationTime string
	// ZipPattern is a regex pattern for selecting files from a zip archive.
	ZipPattern string
	// ExtendSchema allows automatic schema extension on ingestion.
	ExtendSchema bool
	// SkipBatching requests ingestion without waiting for normal batching.
	SkipBatching bool
	// IgnoreSizeLimit ignores the size limit during ingestion.
	// This flag is forwarded to DM; the SDK imposes no upload-size cap.
	IgnoreSizeLimit bool
}

// Validate is retained for API compatibility. Mapping options may coexist, as in
// azkustoingest; direct streaming enforces its own supported options.
func (p *IngestRequestProperties) Validate() error {
	return nil
}

// SynthesizeTags preserves Tags and appends DropByTags with the appropriate prefix.
func (p *IngestRequestProperties) SynthesizeTags() []string {
	var result []string
	result = append(result, p.Tags...)
	for _, t := range p.DropByTags {
		if !strings.HasPrefix(t, "drop-by:") {
			result = append(result, "drop-by:"+t)
		} else {
			result = append(result, t)
		}
	}
	return result
}

// ColumnMapping defines an ingestion column mapping.
type ColumnMapping struct {
	// Name is the column name.
	Name string `json:"columnName"`
	// DataType is the Kusto data type (e.g., "string", "int", "datetime").
	DataType string `json:"columnType,omitempty"`
	// Properties holds format-specific mapping properties.
	Properties map[string]string `json:"properties,omitempty"`
}

// SerializeColumnMappings serializes column mappings to a JSON string.
func SerializeColumnMappings(mappings []ColumnMapping) (string, error) {
	if len(mappings) == 0 {
		return "", nil
	}
	data, err := json.Marshal(mappings)
	if err != nil {
		return "", fmt.Errorf("failed to serialize column mappings: %w", err)
	}
	return string(data), nil
}

// ValidationOption specifies how ingestion input data is validated.
type ValidationOption int8

const (
	// VOUnknown indicates that a validation option was not set.
	VOUnknown ValidationOption = 0
	// SameNumberOfFields requires all ingested records to have the same number of fields.
	SameNumberOfFields ValidationOption = 1
	// IgnoreNonDoubleQuotedFields ignores fields that are not double-quoted.
	IgnoreNonDoubleQuotedFields ValidationOption = 2
)

// ValidationImplication specifies what happens when input validation fails.
type ValidationImplication int8

const (
	// FailIngestion causes the entire ingestion to fail on a validation violation.
	FailIngestion ValidationImplication = 0
	// IgnoreFailures ignores validation policy failures.
	IgnoreFailures ValidationImplication = 1
)

// ValidationPolicy defines the validation policy for ingestion.
// Its enum values and JSON representation match azkustoingest.ValPolicy.
type ValidationPolicy struct {
	// ValidationOptions specifies the validation options.
	ValidationOptions ValidationOption `json:"ValidationOptions"`
	// ValidationImplications specifies what happens on validation failure.
	ValidationImplications ValidationImplication `json:"ValidationImplications"`
}

// IngestRequestPropertiesBuilder provides a fluent builder for IngestRequestProperties.
type IngestRequestPropertiesBuilder struct {
	props IngestRequestProperties
}

// NewIngestRequestPropertiesBuilder creates a new builder.
func NewIngestRequestPropertiesBuilder() *IngestRequestPropertiesBuilder {
	return &IngestRequestPropertiesBuilder{}
}

// WithFormat sets the data format.
func (b *IngestRequestPropertiesBuilder) WithFormat(format DataFormat) *IngestRequestPropertiesBuilder {
	b.props.Format = format
	return b
}

// WithMappingRef sets the ingestion mapping reference.
func (b *IngestRequestPropertiesBuilder) WithMappingRef(ref string) *IngestRequestPropertiesBuilder {
	b.props.IngestionMappingRef = ref
	return b
}

// WithMapping sets the inline ingestion mapping.
func (b *IngestRequestPropertiesBuilder) WithMapping(mapping []ColumnMapping) *IngestRequestPropertiesBuilder {
	b.props.IngestionMapping = mapping
	return b
}

// WithTracking enables operation tracking.
func (b *IngestRequestPropertiesBuilder) WithTracking(enable bool) *IngestRequestPropertiesBuilder {
	b.props.EnableTracking = enable
	return b
}

// WithIgnoreFirstRecord sets whether to ignore the first record.
func (b *IngestRequestPropertiesBuilder) WithIgnoreFirstRecord(ignore bool) *IngestRequestPropertiesBuilder {
	b.props.IgnoreFirstRecord = ignore
	return b
}

// WithIgnoreLastRecordIfInvalid sets whether to ignore the last record if invalid.
func (b *IngestRequestPropertiesBuilder) WithIgnoreLastRecordIfInvalid(ignore bool) *IngestRequestPropertiesBuilder {
	b.props.IgnoreLastRecordIfInvalid = ignore
	return b
}

// WithTags sets extent tags, including explicit "ingest-by:" tags for deduplication.
func (b *IngestRequestPropertiesBuilder) WithTags(tags []string) *IngestRequestPropertiesBuilder {
	b.props.Tags = tags
	return b
}

// WithDropByTags sets the drop-by tags.
func (b *IngestRequestPropertiesBuilder) WithDropByTags(tags []string) *IngestRequestPropertiesBuilder {
	b.props.DropByTags = tags
	return b
}

// WithIfNotExists sets the ingest-by tags checked to prevent duplicate ingestion.
func (b *IngestRequestPropertiesBuilder) WithIfNotExists(tags []string) *IngestRequestPropertiesBuilder {
	b.props.IfNotExists = tags
	return b
}

// WithCreationTime sets the creation time for ingested extents.
func (b *IngestRequestPropertiesBuilder) WithCreationTime(ct string) *IngestRequestPropertiesBuilder {
	b.props.CreationTime = ct
	return b
}

// WithZipPattern sets the zip file pattern.
func (b *IngestRequestPropertiesBuilder) WithZipPattern(pattern string) *IngestRequestPropertiesBuilder {
	b.props.ZipPattern = pattern
	return b
}

// WithExtendSchema enables automatic schema extension.
func (b *IngestRequestPropertiesBuilder) WithExtendSchema(extend bool) *IngestRequestPropertiesBuilder {
	b.props.ExtendSchema = extend
	return b
}

// WithSkipBatching disables batching.
func (b *IngestRequestPropertiesBuilder) WithSkipBatching(skip bool) *IngestRequestPropertiesBuilder {
	b.props.SkipBatching = skip
	return b
}

// Build returns the constructed IngestRequestProperties after validation.
func (b *IngestRequestPropertiesBuilder) Build() (*IngestRequestProperties, error) {
	result := b.props
	if err := result.Validate(); err != nil {
		return nil, err
	}
	return &result, nil
}
