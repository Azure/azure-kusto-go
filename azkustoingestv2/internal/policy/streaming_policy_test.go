// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package policy

import (
	"testing"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

func TestDefaultManagedStreamingPolicy(t *testing.T) {
	policy := NewDefaultManagedStreamingPolicy()

	if policy.DataSizeFactor() != ingestoptions.ManagedStreamingDataSizeFactorDefault {
		t.Errorf("unexpected DataSizeFactor: %f", policy.DataSizeFactor())
	}

	if policy.RetryPolicy() == nil {
		t.Error("RetryPolicy should not be nil")
	}
}

func TestStreamingFailuresDoNotQueueSubsequentCalls(t *testing.T) {
	for _, category := range []ManagedStreamingErrorCategory{
		ErrorCategoryStreamingIngestionOff,
		ErrorCategoryTableConfigurationPreventsStreaming,
		ErrorCategoryThrottled,
	} {
		t.Run(category.String(), func(t *testing.T) {
			p := NewDefaultManagedStreamingPolicy()
			for _, permanent := range []bool{false, true} {
				p.StreamingErrorCallback(nil, "db", "table", ManagedStreamingRequestFailureDetails{
					IsPermanent: permanent, ErrorCategory: category,
				})
				if p.ShouldDefaultToQueuedIngestion(nil, "db", "table") {
					t.Fatalf("previous streaming failure bypassed streaming: permanent=%t", permanent)
				}
			}
		})
	}
}

func TestPolicyWithOptions(t *testing.T) {
	policy := NewDefaultManagedStreamingPolicy(
		WithPolicyDataSizeFactor(2.0),
	)

	if policy.DataSizeFactor() != 2.0 {
		t.Errorf("expected DataSizeFactor 2.0, got %f", policy.DataSizeFactor())
	}
}
