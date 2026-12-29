// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package ingestoptions

import (
	"testing"
	"time"
)

func TestManagedStreamingRetryDelayMatchesLegacyRandomization(t *testing.T) {
	p := CreateDefaultManagedStreamingRetryPolicy().(*managedStreamingRetryPolicy)
	samples := []float64{0, 0.5, 0.75, 0.25}
	calls := 0
	p.random = func() float64 {
		sample := samples[calls]
		calls++
		return sample
	}

	// Reuse the policy for two calls, each restarting its attempt index at zero.
	for i, tc := range []struct {
		attempt int
		want    time.Duration
	}{
		{0, 500 * time.Millisecond},
		{1, 2 * time.Second},
		{0, 1250 * time.Millisecond},
		{1, 1500 * time.Millisecond},
	} {
		if got := p.GetDelay(tc.attempt); got != tc.want {
			t.Fatalf("retry %d: got %v, want %v", i, got, tc.want)
		}
		if calls != i+1 {
			t.Fatalf("retry %d reused a precomputed random delay", i)
		}
	}
}

func TestDefaultManagedStreamingRetryDelayBounds(t *testing.T) {
	p := CreateDefaultManagedStreamingRetryPolicy()
	for range 32 {
		for _, tc := range []struct {
			attempt int
			min     time.Duration
			max     time.Duration
		}{
			{0, 500 * time.Millisecond, 1500 * time.Millisecond},
			{1, time.Second, 3 * time.Second},
		} {
			if got := p.GetDelay(tc.attempt); got < tc.min || got > tc.max {
				t.Fatalf("attempt %d: delay %v outside [%v, %v]", tc.attempt, got, tc.min, tc.max)
			}
		}
	}
}
