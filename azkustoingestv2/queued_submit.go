// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/httpclient"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/utils"
)

const queuedSubmitMaxRetryAfter = 60 * time.Second

func defaultQueuedSubmitRetryPolicy() ingestoptions.IngestRetryPolicy {
	return ingestoptions.NewSimpleRetryPolicy(10*time.Second, 2)
}

type queuedSubmitError struct {
	cause          error
	safeToResubmit bool
	retryAfter     string
}

var queuedSubmitURLPattern = regexp.MustCompile(`(?i)https?://[^\s"'<>]+`)

func (e *queuedSubmitError) Error() string {
	return queuedSubmitURLPattern.ReplaceAllString(e.cause.Error(), "[redacted URL]")
}

func (e *queuedSubmitError) Unwrap() error { return e.cause }

func (c *QueuedIngestClient) submitWithRetries(ctx context.Context, database, table string, request *ingestRequest) (*ingestoptions.IngestResponse, error) {
	for retry := 0; ; retry++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		response, err := c.apiClient.PostQueuedIngest(ctx, database, table, request)
		if err == nil {
			return response, nil
		}
		if ctx.Err() != nil {
			return nil, err
		}
		var failure *queuedSubmitError
		if !errors.As(err, &failure) || !failure.safeToResubmit || !c.submitRetryPolicy.ShouldRetry(retry) {
			return nil, err
		}
		retryAfter := parseQueuedRetryAfter(failure.retryAfter, time.Now())
		if retryAfter > queuedSubmitMaxRetryAfter {
			return nil, fmt.Errorf("queued submit Retry-After exceeds %s: %w", queuedSubmitMaxRetryAfter, err)
		}
		delay := max(time.Duration(0), c.submitRetryPolicy.GetDelay(retry), retryAfter)
		if delay > 0 {
			jitter := time.Duration(rand.Int63n(int64(time.Second)))
			delay = min(delay, time.Duration(1<<63-1)-jitter) + jitter
		}
		c.logger.Warn("retrying queued ingestion submission",
			"database", database, "table", table, "retry", retry+1, "delay", delay, "error", utils.SafeError(err))
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("queued submission retry canceled: %w", errors.Join(ctx.Err(), err))
		case <-timer.C:
		}
	}
}

func classifyQueuedSubmitFailure(resp *http.Response, err error) error {
	if resp != nil {
		return unknownQueuedSubmitOutcome(resp.StatusCode, err)
	}
	var transportError *httpclient.TransportError
	if errors.As(err, &transportError) {
		var opError *net.OpError
		var dnsError *net.DNSError
		if errors.As(transportError.Cause, &opError) && opError.Op == "dial" ||
			errors.As(transportError.Cause, &dnsError) {
			return &queuedSubmitError{
				cause: ingestoptions.NewIngestError(
					"could not connect to DM; the queued ingestion request was not sent", err, false),
				safeToResubmit: true,
			}
		}
		return unknownQueuedSubmitOutcome(0, err)
	}
	return &queuedSubmitError{cause: fmt.Errorf("queued ingest POST failed: %w", err)}
}

func unknownQueuedSubmitOutcome(status int, cause error) error {
	err := ingestoptions.NewIngestError(
		"queued ingestion request may have reached DM; outcome is unknown and resubmitting may ingest the data twice. OperationId unknown",
		cause, false)
	err.HTTPStatusCode = status
	return &queuedSubmitError{cause: err}
}

func parseQueuedRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if strings.IndexFunc(value, func(r rune) bool { return r < '0' || r > '9' }) == -1 {
		seconds, err := strconv.ParseUint(value, 10, 64)
		if err != nil || seconds > uint64(queuedSubmitMaxRetryAfter/time.Second) {
			return queuedSubmitMaxRetryAfter + time.Second
		}
		return time.Duration(seconds) * time.Second
	}
	at, err := http.ParseTime(value)
	if err != nil {
		return 0
	}
	return max(time.Duration(0), at.Sub(now))
}
