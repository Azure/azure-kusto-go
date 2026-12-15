// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingestv2"
)

func TestPollIngestionStatusDeadline(t *testing.T) {
	for _, pollError := range []bool{false, true} {
		name := "in-progress"
		if pollError {
			name = "poll-error"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
				defer cancel()
				start := time.Now()
				calls := 0
				err := pollIngestionStatus(ctx, func(context.Context) (*azkustoingestv2.OperationStatus, error) {
					calls++
					if pollError {
						return nil, errors.New("temporary status failure")
					}
					return &azkustoingestv2.OperationStatus{InProgress: 1}, nil
				})
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected deadline exceeded, got %v", err)
				}
				if elapsed := time.Since(start); elapsed != 12*time.Second {
					t.Fatalf("polling did not stop at the deadline: %v", elapsed)
				}
				if calls != 3 {
					t.Fatalf("expected three polls before the deadline, got %d", calls)
				}
			})
		})
	}
}

func TestPollIngestionStatusCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	err := pollIngestionStatus(ctx, func(context.Context) (*azkustoingestv2.OperationStatus, error) {
		calls++
		cancel()
		return nil, ctx.Err()
	})
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("expected cancellation after one poll, got err=%v calls=%d", err, calls)
	}
}

func TestPollIngestionStatusFailure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		summary azkustoingestv2.OperationStatus
	}{
		{"failed", azkustoingestv2.OperationStatus{Failed: 1}},
		{"partial-success", azkustoingestv2.OperationStatus{Succeeded: 1, Failed: 1}},
		{"failure-with-in-progress", azkustoingestv2.OperationStatus{Failed: 1, InProgress: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			err := pollIngestionStatus(t.Context(), func(context.Context) (*azkustoingestv2.OperationStatus, error) {
				calls++
				return &tc.summary, nil
			})
			if err == nil || calls != 1 {
				t.Fatalf("expected ingestion failure after one poll, got err=%v calls=%d", err, calls)
			}
		})
	}
}

func TestPollIngestionStatusRetriesAndCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		err := pollIngestionStatus(t.Context(), func(context.Context) (*azkustoingestv2.OperationStatus, error) {
			calls++
			switch calls {
			case 1:
				return nil, errors.New("temporary status failure")
			case 2:
				return &azkustoingestv2.OperationStatus{InProgress: 1}, nil
			default:
				return &azkustoingestv2.OperationStatus{Succeeded: 1}, nil
			}
		})
		if err != nil || calls != 3 {
			t.Fatalf("expected success after retrying, got err=%v calls=%d", err, calls)
		}
	})
}
