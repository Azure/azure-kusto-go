package azkustodata

import (
	"context"
	"fmt"
	"github.com/Azure/azure-kusto-go/azkustodata/errors"
	"github.com/google/uuid"
	"io"
	"net/url"
	"strings"
	"time"
)

type DataFormatForStreaming interface {
	CamelCase() string
	KnownOrDefault() DataFormatForStreaming
}

var (
	streamingIngestDefaultTimeout = 10 * time.Minute
)

func (c *Conn) StreamIngest(ctx context.Context, db, table string, payload io.Reader, format DataFormatForStreaming, mappingName string, clientRequestId string, isBlobUri bool) error {
	var closeablePayload io.ReadCloser
	var ok bool
	if closeablePayload, ok = payload.(io.ReadCloser); !ok {
		closeablePayload = io.NopCloser(payload)
	}

	streamUrl, err := url.Parse(c.endStreamIngest.String())
	if err != nil {
		closeRequestBody(closeablePayload)
		return errors.ES(errors.OpIngestStream, errors.KClientArgs, "could not parse the stream endpoint(%s): %s", c.endStreamIngest.String(), err).SetNoRetry()
	}
	for _, name := range []string{db, table} {
		if !isValidStreamingPathSegment(name) {
			closeRequestBody(closeablePayload)
			return errors.ES(errors.OpIngestStream, errors.KClientArgs, "invalid database or table name for streaming ingestion: %q", name).SetNoRetry()
		}
	}
	path, err := url.JoinPath(streamUrl.Path, db, table)
	if err != nil {
		closeRequestBody(closeablePayload)
		return errors.ES(errors.OpIngestStream, errors.KClientArgs, "could not join the stream endpoint(%s) with the db(%s) and table(%s): %s", c.endStreamIngest.String(), db, table, err).SetNoRetry()
	}
	streamUrl.Path = path

	qv := url.Values{}
	if mappingName != "" {
		qv.Add("mappingName", mappingName)
	}
	qv.Add("streamFormat", format.KnownOrDefault().CamelCase())
	if isBlobUri {
		qv.Add("sourceKind", "uri")
	}
	streamUrl.RawQuery = qv.Encode()

	if clientRequestId == "" {
		clientRequestId = "KGC.executeStreaming;" + uuid.New().String()
	}

	properties := requestProperties{}
	properties.ClientRequestID = clientRequestId
	headers := c.getHeaders(properties)
	headers.Del("Content-Type")
	if !isBlobUri {
		headers.Add("Content-Encoding", "gzip")
	}

	if _, ok := ctx.Deadline(); !ok {
		ctx, _ = context.WithTimeout(ctx, streamingIngestDefaultTimeout)
	}

	_, body, err := c.doRequestImpl(ctx, errors.OpIngestStream, streamUrl, closeablePayload, headers, fmt.Sprintf("With db: %s, table: %s, mappingName: %s, clientRequestId: %s", db, table, mappingName, clientRequestId))
	if body != nil {
		body.Close()
	}

	if err != nil {
		// Client-side argument errors (e.g. an untrusted endpoint) are never transient; keep their no-retry classification.
		if e, ok := err.(*errors.Error); ok && e.Kind == errors.KClientArgs {
			return e
		}
		return errors.E(errors.OpIngestStream, errors.KHTTPError, fmt.Errorf("streaming ingestion failed: endpoint(%s): %w", streamUrl.String(), err))
	}

	return nil
}

// isValidStreamingPathSegment reports whether name can be used as a single segment of the streaming ingestion URL path.
func isValidStreamingPathSegment(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\\")
}
