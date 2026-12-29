// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"fmt"
	"testing"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/policy"
)

// We test the categorizeError and isPermError functions indirectly by
// creating errors and testing them through the policy.

func TestManagedStreamingPolicy_ErrorCallback_StreamingOff(t *testing.T) {
	p := policy.NewDefaultManagedStreamingPolicy()

	// Simulate streaming off error
	p.StreamingErrorCallback(nil, "testdb", "testtable", policy.ManagedStreamingRequestFailureDetails{
		IsPermanent:   true,
		ErrorCategory: policy.ErrorCategoryStreamingIngestionOff,
	})

	// Permanent errors must not cause later requests to bypass streaming.
	if p.ShouldDefaultToQueuedIngestion(nil, "testdb", "testtable") {
		t.Error("permanent streaming-off errors must not default to queued")
	}
}

func TestManagedStreamingPolicy_ErrorCallback_TableConfig(t *testing.T) {
	p := policy.NewDefaultManagedStreamingPolicy()

	p.StreamingErrorCallback(nil, "testdb", "testtable", policy.ManagedStreamingRequestFailureDetails{
		IsPermanent:   true,
		ErrorCategory: policy.ErrorCategoryTableConfigurationPreventsStreaming,
	})

	if p.ShouldDefaultToQueuedIngestion(nil, "testdb", "testtable") {
		t.Error("permanent table configuration errors must not default to queued")
	}
}

func TestManagedStreamingPolicy_ErrorCallback_Throttled(t *testing.T) {
	p := policy.NewDefaultManagedStreamingPolicy()

	p.StreamingErrorCallback(nil, "testdb", "testtable", policy.ManagedStreamingRequestFailureDetails{
		IsPermanent:   false,
		ErrorCategory: policy.ErrorCategoryThrottled,
	})

	if p.ShouldDefaultToQueuedIngestion(nil, "testdb", "testtable") {
		t.Error("transient throttling must not cause subsequent calls to bypass streaming")
	}
}

func TestManagedStreamingPolicy_SuccessClears(t *testing.T) {
	p := policy.NewDefaultManagedStreamingPolicy()

	// Report a transient failure followed by a successful streaming attempt.
	p.StreamingErrorCallback(nil, "testdb", "testtable", policy.ManagedStreamingRequestFailureDetails{
		IsPermanent:   false,
		ErrorCategory: policy.ErrorCategoryTableConfigurationPreventsStreaming,
	})

	p.StreamingSuccessCallback(nil, "testdb", "testtable", policy.ManagedStreamingRequestSuccessDetails{})

	if p.ShouldDefaultToQueuedIngestion(nil, "testdb", "testtable") {
		t.Error("subsequent calls should remain eligible for streaming")
	}
}

func TestManagedStreamingPolicy_DifferentTables(t *testing.T) {
	p := policy.NewDefaultManagedStreamingPolicy()

	p.StreamingErrorCallback(nil, "testdb", "table1", policy.ManagedStreamingRequestFailureDetails{
		IsPermanent:   false,
		ErrorCategory: policy.ErrorCategoryTableConfigurationPreventsStreaming,
	})

	// A failure must not change routing for another table either.
	if p.ShouldDefaultToQueuedIngestion(nil, "testdb", "table2") {
		t.Error("a failure must not change another table's routing")
	}
}

func TestIngestServiceError_IsNonPermanent(t *testing.T) {
	err := ingestoptions.NewIngestServiceError("transient", nil, 500, "")
	if err.IsPermanent {
		t.Error("IngestServiceError should be non-permanent")
	}
}

func TestIngestError_Unwrap(t *testing.T) {
	cause := fmt.Errorf("root cause")
	err := ingestoptions.NewIngestError("wrapped", cause, false)
	if err.Unwrap() != cause {
		t.Error("Unwrap should return the cause")
	}
}
