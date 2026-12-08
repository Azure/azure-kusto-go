// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package policy

import (
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

// ManagedStreamingErrorCategory represents categories of errors during managed streaming.
type ManagedStreamingErrorCategory int

const (
	// ErrorCategoryRequestPropertiesPreventStreaming indicates streaming cannot be performed
	// due to the properties of the request itself.
	ErrorCategoryRequestPropertiesPreventStreaming ManagedStreamingErrorCategory = iota

	// ErrorCategoryTableConfigurationPreventsStreaming indicates streaming cannot be performed
	// due to a conflicting table configuration.
	ErrorCategoryTableConfigurationPreventsStreaming

	// ErrorCategoryStreamingIngestionOff indicates streaming cannot be performed
	// due to service configuration.
	ErrorCategoryStreamingIngestionOff

	// ErrorCategoryThrottled indicates the streaming endpoint is throttled (HTTP 429).
	ErrorCategoryThrottled

	// ErrorCategoryOther covers all other streaming errors.
	ErrorCategoryOther

	// ErrorCategoryUnknown covers unexpected error types.
	ErrorCategoryUnknown
)

// String returns the string representation of the error category.
func (c ManagedStreamingErrorCategory) String() string {
	switch c {
	case ErrorCategoryRequestPropertiesPreventStreaming:
		return "REQUEST_PROPERTIES_PREVENT_STREAMING"
	case ErrorCategoryTableConfigurationPreventsStreaming:
		return "TABLE_CONFIGURATION_PREVENTS_STREAMING"
	case ErrorCategoryStreamingIngestionOff:
		return "STREAMING_INGESTION_OFF"
	case ErrorCategoryThrottled:
		return "THROTTLED"
	case ErrorCategoryOther:
		return "OTHER_ERRORS"
	default:
		return "UNKNOWN_ERRORS"
	}
}

// ManagedStreamingRequestFailureDetails contains details about a failed streaming request.
type ManagedStreamingRequestFailureDetails struct {
	Duration      time.Duration
	IsPermanent   bool
	ErrorCategory ManagedStreamingErrorCategory
	Err           error
}

// ManagedStreamingRequestSuccessDetails contains details about a successful streaming request.
type ManagedStreamingRequestSuccessDetails struct {
	Duration time.Duration
}

// ManagedStreamingPolicy controls managed streaming client behavior on errors.
type ManagedStreamingPolicy interface {
	// RetryPolicy returns the retry policy for streaming attempts.
	RetryPolicy() ingestoptions.IngestRetryPolicy

	// DataSizeFactor returns the size factor for determining the streaming size threshold.
	DataSizeFactor() float64

	// ShouldDefaultToQueuedIngestion returns true if this request should skip
	// streaming and go directly to queued ingestion.
	ShouldDefaultToQueuedIngestion(source ingestoptions.IngestionSource, database, table string) bool

	// StreamingErrorCallback is called when a streaming error occurs.
	StreamingErrorCallback(source ingestoptions.IngestionSource, database, table string, details ManagedStreamingRequestFailureDetails)

	// StreamingSuccessCallback is called when streaming succeeds.
	StreamingSuccessCallback(source ingestoptions.IngestionSource, database, table string, details ManagedStreamingRequestSuccessDetails)
}

// DefaultManagedStreamingPolicy is the default policy for managed streaming.
// Each call selects its ingestion path independently, matching azkustoingest.
type DefaultManagedStreamingPolicy struct {
	dataSizeFactor             float64
	retryPolicy                ingestoptions.IngestRetryPolicy
}

// DefaultManagedStreamingPolicyOption configures a DefaultManagedStreamingPolicy.
type DefaultManagedStreamingPolicyOption func(*DefaultManagedStreamingPolicy)

// WithPolicyDataSizeFactor sets the data size factor.
func WithPolicyDataSizeFactor(v float64) DefaultManagedStreamingPolicyOption {
	return func(p *DefaultManagedStreamingPolicy) { p.dataSizeFactor = v }
}

// WithPolicyRetryPolicy sets the retry policy.
func WithPolicyRetryPolicy(v ingestoptions.IngestRetryPolicy) DefaultManagedStreamingPolicyOption {
	return func(p *DefaultManagedStreamingPolicy) { p.retryPolicy = v }
}

// NewDefaultManagedStreamingPolicy creates a new DefaultManagedStreamingPolicy.
func NewDefaultManagedStreamingPolicy(opts ...DefaultManagedStreamingPolicyOption) *DefaultManagedStreamingPolicy {
	p := &DefaultManagedStreamingPolicy{
		dataSizeFactor:             ingestoptions.ManagedStreamingDataSizeFactorDefault,
		retryPolicy:                ingestoptions.CreateDefaultManagedStreamingRetryPolicy(),
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

func (p *DefaultManagedStreamingPolicy) RetryPolicy() ingestoptions.IngestRetryPolicy {
	return p.retryPolicy
}

func (p *DefaultManagedStreamingPolicy) DataSizeFactor() float64 {
	return p.dataSizeFactor
}

func (p *DefaultManagedStreamingPolicy) ShouldDefaultToQueuedIngestion(source ingestoptions.IngestionSource, database, table string) bool {
	return false
}

func (p *DefaultManagedStreamingPolicy) StreamingErrorCallback(source ingestoptions.IngestionSource, database, table string, details ManagedStreamingRequestFailureDetails) {
}

func (p *DefaultManagedStreamingPolicy) StreamingSuccessCallback(source ingestoptions.IngestionSource, database, table string, details ManagedStreamingRequestSuccessDetails) {
}
