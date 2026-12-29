# azkustoingestv2 — Azure Data Explorer Ingestion SDK v2

The `azkustoingestv2` module provides the next-generation ingestion client for Azure Data Explorer (Kusto).
It implements queued, streaming, and managed streaming ingestion with `azkustoingest`-style
`FromFile(ctx, path, options...)` and `FromReader(ctx, reader, options...)` methods.
Database and table are client defaults or per-call options, not positional arguments.
The unshipped `Ingest(ctx, database, table, source, props)` API has been replaced.

## Installation

```bash
go get github.com/Azure/azure-kusto-go/azkustoingestv2
```

## Overview

The SDK provides three client types for different ingestion scenarios:

| Client | Use Case | How It Works |
|--------|----------|--------------|
| `QueuedIngestClient` | Batch/high-volume ingestion | Uploads data to blob → submits to DM service → batched ingestion |
| `StreamingIngestClient` | Low-latency, small payloads | Sends data directly to engine endpoint |
| `ManagedStreamingIngestClient` | Best of both worlds | Selects streaming or queued by size; falls back after exhausted transient streaming retries |

## Quick Start

### Streaming Ingestion (simplest)

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/Azure/azure-kusto-go/azkustoingestv2"
    "github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
    "github.com/Azure/azure-sdk-for-go/sdk/azidentity"
)

func main() {
    ctx := context.Background()

    // Uses the identity signed in through `az login`; never log the token.
    credential, err := azidentity.NewAzureCLICredential(nil)
    if err != nil {
        log.Fatal(err)
    }
    tokenProvider := func(ctx context.Context) (string, error) {
        token, err := credential.GetToken(ctx, policy.TokenRequestOptions{
            Scopes: []string{"https://kusto.kusto.windows.net/.default"},
        })
        if err != nil {
            return "", err
        }
        return token.Token, nil
    }
    client, err := azkustoingestv2.NewStreamingClient(
        "https://mycluster.kusto.windows.net",
        azkustoingestv2.WithTokenProvider(tokenProvider),
        azkustoingestv2.WithDefaultDatabase("mydb"),
        azkustoingestv2.WithDefaultTable("mytable"),
    )
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    resp, err := client.FromFile(ctx, "data.csv",
        azkustoingestv2.FileFormat(azkustoingestv2.CSV),
    )
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("Ingested via %s\n", resp.Kind)
}
```

Direct streaming sends local file and stream data incrementally, applying gzip
when eligible without buffering the complete input. Like `azkustoingest`, it delegates
streaming size enforcement to the service. Managed ingestion still uses a bounded
prefix to choose streaming or queued ingestion.

### Managed Streaming (recommended for production)

```go
client, err := azkustoingestv2.NewManagedStreamingClient(
    "https://mycluster.kusto.windows.net", // Engine or DM URL
    azkustoingestv2.WithTokenProvider(myTokenProvider),
)
if err != nil {
    log.Fatal(err)
}
defer client.Close()

resp, err := client.FromFile(ctx, "data.json",
    azkustoingestv2.Database("mydb"),
    azkustoingestv2.Table("mytable"),
    azkustoingestv2.IngestionMappingRef("MyJsonMapping", azkustoingestv2.JSON),
)
if err != nil {
    log.Fatal(err)
}
fmt.Printf("Used %s path\n", resp.Kind) // "Streaming" or "Queued"
```

### Queued Ingestion with Status Tracking

```go
client, err := azkustoingestv2.NewQueuedClient(
    "https://ingest-mycluster.kusto.windows.net",
    azkustoingestv2.WithTokenProvider(myTokenProvider),
)
if err != nil {
    log.Fatal("Could not create queued ingestion client")
}
defer client.Close()

// FromFile accepts existing blob URIs as well as local paths.
resp, err := client.FromFile(ctx,
    "https://storage.blob.core.windows.net/container/data.json?sas=...",
    azkustoingestv2.Database("mydb"),
    azkustoingestv2.Table("mytable"),
    azkustoingestv2.FileFormat(azkustoingestv2.JSON),
    azkustoingestv2.FlushImmediately(),
    azkustoingestv2.EnableTracking(),
)
if err != nil {
    log.Fatal("Could not submit ingestion request")
}

// Poll for completion
op := &azkustoingestv2.IngestionOperation{
    Database:    "mydb",
    Table:       "mytable",
    OperationID: resp.Response.OperationID,
    IngestKind:  resp.Kind,
}

result, err := client.PollForCompletion(ctx, op,
    azkustoingestv2.WithPollingInterval(5*time.Second),
    azkustoingestv2.WithPollingTimeout(5*time.Minute),
)
if result != nil && result.Status != nil {
    status := result.Status
    log.Printf("Ingestion status: operationID=%s succeeded=%d failed=%d canceled=%d inProgress=%d",
        op.OperationID, status.Succeeded, status.Failed, status.Canceled, status.InProgress)
}
if err != nil {
    reason := "failed"
    switch {
    case errors.Is(err, context.Canceled):
        reason = "canceled"
    case errors.Is(err, context.DeadlineExceeded):
        reason = "timed out"
    }
    log.Fatalf("Ingestion %s: operationID=%s", reason, op.OperationID)
}
fmt.Printf("Ingestion completed: operationID=%s\n", op.OperationID)
```

The fragment uses the standard-library `context`, `errors`, `fmt`, `log`, and
`time` packages. Log only selected diagnostic fields: service-supplied blob paths,
messages, and raw errors may contain credentials. The example deliberately omits
them; the full polling response remains available to the application.

`PollForCompletion` is explicit: `EnableTracking` only enables service-side tracking,
not background polling. Enable it when a queued operation ID is needed, including
managed-streaming fallback. Direct streaming does not provide a tracked operation ID.
Queued and managed clients implement `OperationPoller`;
managed requests that used direct streaming cannot be polled. Defaults are a
30-second interval and a 5-minute timeout. Context cancellation or an earlier
context deadline stops polling, including an in-flight status request. Failed or
canceled ingestions return their final status with an error; status-request errors
stop polling without automatically retrying or resubmitting ingestion.

## Queued Submission Retries

Queued ingestion retries the DM submission after a connection-establishment
failure, HTTP 429, or an explicit service `@permanent: false` response (except
HTTP 404). This also covers managed streaming's queued path. Each retry reuses
the same request, blob URLs, and source IDs; it does not upload data again.

The default is three total attempts, ten seconds apart plus up to one second
of jitter. `Retry-After` seconds and HTTP dates are honored up to 60 seconds;
longer waits return the error instead. Context cancellation stops retries.
Configure queued and managed clients with
`WithQueuedSubmitRetryPolicy(ingestoptions.NewSimpleRetryPolicy(interval, retries))`.
Use zero retries to disable; custom policies receive zero-based retry indices.

```go
// Applies to queued clients and the queued path of managed streaming clients.
client, err := azkustoingestv2.NewQueuedClient(dmURL,
    azkustoingestv2.WithTokenProvider(tokenFunc),
    azkustoingestv2.WithQueuedSubmitRetryPolicy(
        ingestoptions.NewSimpleRetryPolicy(5*time.Second, 2), // Three total attempts.
    ),
)

// To disable automatic queued submission retries, pass this client option instead:
// azkustoingestv2.WithQueuedSubmitRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 0))
```

`IsPermanent` describes the error; it is not permission to resubmit ingestion.
The SDK separately decides whether the queued submission is safe to retry.
That decision is internal, not an additional service field or client option.

| Queued submission failure | Automatic resubmission, if policy allows |
|---------------------------|------------------------------------------|
| Connection could not be established (DNS, refusal, dial timeout) | Yes; the request was not sent. |
| HTTP 429 | Yes. |
| Explicit service `@permanent: false`, except HTTP 404 | Yes. |
| Generic 5xx without the explicit flag | No, even though the error is classified as non-permanent. |
| Permanent service error other than HTTP 429, or HTTP 404 | No. |
| Read/write failure, lost response, or unreadable/incomplete success | No; acceptance may already have occurred. |

Read timeouts, lost responses, and unreadable or incomplete successful responses
are not automatically retried: DM may already have accepted the request. These
errors warn that the outcome is unknown and resubmitting can duplicate ingestion.
A generic 5xx without the explicit service flag is not automatically retried.
These retries do not change direct streaming, storage uploads, or status polling.

## Sources and Ownership

| Input | Public method | Format selection |
|-------|---------------|------------------|
| Local file | `FromFile(ctx, path, options...)` | Explicit `FileFormat`, mapping option, or filename inference; defaults to CSV. |
| Existing HTTP(S) blob | `FromFile(ctx, blobURL, options...)` | Explicit format or URI-path inference; SAS query strings do not affect inference. |
| `io.Reader` | `FromReader(ctx, reader, options...)` | Explicit format or mapping option; defaults to CSV. |
| Multiple existing blobs | `IngestBlobs(ctx, sources, options...)` on queued clients | Each `BlobSource` supplies format/source metadata; request format can override it. |

Clients close SDK-opened file handles when `FromFile` returns, on success
or failure and after any managed retries or queued fallback. Readers passed to
`FromReader` remain **caller-owned and open by default**, matching `azkustoingest`.
Use `WithLeaveOpen(false)` to transfer closing responsibility to the SDK;
all ingestion modes then close the reader when the complete call finishes,
on success or failure, after any retries/fallback, or earlier when cancellation
or a failed upload requires unblocking an active read. Closing can interrupt a
blocked read only if the reader's `Close` unblocks `Read`; caller-owned input must
be unblocked by the caller. A reader closed to abort an upload cannot be retried.
The default was previously SDK-close: applications relying on that behavior must
now opt in explicitly.
Caller-owned readers must eventually be closed by the caller. Reusing one also
requires rewinding or otherwise supplying unread data; leaving it open does not
rewind it or make concurrent use safe.

Local files are retained by default. Pass `DeleteSource()` to `FromFile` to delete
a local source after a successful request in queued, direct-streaming, or managed
mode. The SDK closes its file handle before deletion, including on Windows, and
waits until managed retries/fallback have finished. For queued requests, deletion
follows successful upload and queued submission, **not** final ingestion completion.
An ingestion error leaves the local file in place, even if server acceptance is
ambiguous. `FromReader`, blob URIs, and `IngestBlobs` reject `DeleteSource` locally;
it never deletes a remote blob.

If ingestion succeeds but closing or deleting the file fails, the call returns
the accepted response **and** a permanent `IngestClientError` wrapping the cleanup
error. The error explicitly warns not to resubmit ingestion. Retain the response
for operation reconciliation and retry local cleanup separately after resolving
the cause, such as another process holding the file open.

Queued-upload retries rewind seekable readers to **offset zero**, matching
`azkustoingest`. The first attempt starts at the reader's current position, so a retry
can include bytes skipped before ingestion. Non-seekable upload failures return
an error rather than retrying consumed data. Managed streaming retries replay
their prepared payload.

After Azure Storage SDK retries, storage upload errors (including HTTP 403 and
429) can trigger an outer retry against the next configured Blob container or
OneLake folder, matching the container cycling in `azkustoingest`. Outer uploads
try each listed destination at most once, with a hard maximum of **three total
attempts** (one initial attempt plus up to two retries), matching `azkustoingest`.
This outer retry behavior is fixed: there is no custom upload retry policy or
added delay between destinations. Retries require a seekable reader and respect
caller cancellation.
Azure Storage SDK retries within each attempt and managed-streaming retry
policies remain separate and unchanged. Invalid input is not retried; exhausted
retries retain the last storage error. Remove previous `WithRetryPolicy` uses;
there is no replacement upload option.

Upload destinations still come exclusively from the DM configuration API.
V2 health-ranks **Blob accounts** and **OneLake folders** separately, using
recent weighted success rates in six 10-second buckets and the health tiers in
`azkustoingest`.
Equal-health destinations retain round-robin ordering. Each upload gets its own
ranked retry order; unhealthy destinations remain available as fallbacks, and
expired history ages out. Health survives configuration refresh and SAS renewal.
Local input/read failures and caller cancellation do not lower destination health.
The explicit upload method or DM `preferredUploadMethod` still selects Blob
versus OneLake before ranking; retries never switch between the two types.

### Per-call Options

```go
// Declare already-compressed data; the SDK must not gzip it again.
resp, err := client.FromFile(ctx, "data.csv.gz",
    azkustoingestv2.Database("mydb"), azkustoingestv2.Table("mytable"),
    azkustoingestv2.CompressionType(ingestoptions.CompressionGZip),
)

// Optional physical blob size avoids a managed-ingestion size lookup.
resp, err = client.FromFile(ctx, blobURL,
    azkustoingestv2.Database("mydb"), azkustoingestv2.Table("mytable"),
    azkustoingestv2.FileFormat(azkustoingestv2.JSON),
    azkustoingestv2.RawDataSize(1024000),
)

// Plain io.Reader is accepted. Close a caller-owned reader yourself.
resp, err = client.FromReader(ctx, myReader,
    azkustoingestv2.Database("mydb"), azkustoingestv2.Table("mytable"),
    azkustoingestv2.FileFormat(azkustoingestv2.CSV),
)

// If myReadCloser implements Close, transfer ownership for the entire call.
resp, err = client.FromReader(ctx, myReadCloser,
    azkustoingestv2.Database("mydb"), azkustoingestv2.Table("mytable"),
    azkustoingestv2.WithLeaveOpen(false),
)

// Opt in to deleting a local file after a successful ingestion request.
resp, err = client.FromFile(ctx, "data.csv",
    azkustoingestv2.Database("mydb"), azkustoingestv2.Table("mytable"),
    azkustoingestv2.DeleteSource(),
)
```

| Option | Meaning |
|--------|---------|
| `Database(name)`, `Table(name)` | Override the immutable client destination defaults for this request. Both destinations are required after resolution. |
| `FileFormat(format)` | Set encoding explicitly. Root constants such as `CSV`, `JSON`, `MultiJSON`, `Parquet` alias the `ingestoptions` formats. |
| `IngestionMappingRef(name, format)` | Select a pre-created mapping and set the input format. Supported by all modes. |
| `IngestionMapping(columns, format)` | Supply V2 `ColumnMapping` values or matching JSON string/bytes, and set format. Queued and managed only; direct streaming rejects inline mappings. |
| `FlushImmediately()` | Set queued `SkipBatching`; does not wait for engine ingestion. |
| `EnableTracking()` | Enable queued operation tracking. Poll explicitly; direct streaming is not tracked. |
| `IgnoreFirstRecord()` | Set the queued header-skip property. It is not applied on direct streaming. |
| `Tags(values)` | Attach extent tags on queued ingestion; include `ingest-by:` explicitly where needed. |
| `IfNotExists(tagsJSON)` | Check ingest-by keys supplied as JSON-array text, e.g. `["tag1"]`, without attaching tags. Plain `"tag1"` is rejected. |
| `IgnoreSizeLimit()` | Forward the service-side queued flag; not a promise that service/storage accepts arbitrary size. |
| `SetCreationTime(time)` | Set queued extent creation time in UTC, affecting retention. |
| `CompressionType(compression)` | Declare existing gzip/ZIP compression. Does not itself compress input. |
| `DontCompress()` | Disable automatic gzip for local files/readers without clearing declared compression. |
| `DeleteSource()` | Delete a local file after a successful `FromFile` request, in all modes; close before deleting. Queued submission does not wait for final ingestion. |
| `WithLeaveOpen(bool)` | `FromReader` ownership; default true. No effect on SDK-opened local files or existing blob URIs. |
| `WithSourceID(uuid)` | Supply a source correlation ID; not a deduplication or transaction ID. |
| `RawDataSize(bytes)` | Physical existing-blob size for routing; zero means unknown. Unlike the documented uncompressed-size hint in `azkustoingest`, this sets V2 `BlobExactSize`. Local input size is measured, not overridden. |
| `RequestProperties(props)` | Apply the complete V2 properties struct below. Later options override earlier values; this option replaces the entire property set. Source/destination options are separate. |

Use V2's own options after changing imports; `azkustoingest.FileOption` and V2 `FileOption`
are different Go types. V2 retains `ExtendedIngestResponse` and its operation APIs.
There is no equivalent to the Azure Table `ReportResultToTable` in `azkustoingest`: use V2
`EnableTracking` and polling. V2's `DeleteSource()` provides local-file deletion
through `FromFile`; it does not delete remote source blobs.

## Ingestion Properties

Use `RequestProperties` for properties without a convenience option or to pass
builder-created properties:

```go
props := &ingestoptions.IngestRequestProperties{
    Format:              ingestoptions.FormatJSON,
    IngestionMappingRef: "MyMapping",     // Reference to pre-defined mapping
    SkipBatching:        true,            // Skip batching (queued only)
    EnableTracking:      true,            // Enable service-side status tracking
    IgnoreFirstRecord:   true,            // Skip header row (CSV)
    IfNotExists:         []string{"unique-tag"}, // Batch guard, not record-level dedup
    DropByTags:          []string{"v1"},  // Extent drop-by tags
    Tags:                []string{"ingest-by:unique-tag"}, // Ingest-by dedup tags
}
resp, err := client.FromFile(ctx, "data.json",
    azkustoingestv2.Database("mydb"), azkustoingestv2.Table("mytable"),
    azkustoingestv2.RequestProperties(props),
)
```

| Property | Meaning / default | Applicable route |
|----------|-------------------|------------------|
| `Format` | Source encoding; empty resolves from source/path, then CSV. | All |
| `IngestionMappingRef` | Name of a pre-created mapping; empty means none. | All |
| `IngestionMapping` | Inline column array; absent means none. May coexist with the reference in queued requests, subject to service acceptance. | Queued; preserved by managed fallback |
| `EnableTracking` | Default false; enables service operation status, not automatic polling. | Queued |
| `IgnoreFirstRecord` | Default false; asks the service to skip a header/first record. | Queued |
| `IgnoreLastRecordIfInvalid` | Default false; asks the service to ignore an invalid final record. | Queued |
| `Tags` | Extent tags, including explicit `ingest-by:` tags. Empty by default. | Queued |
| `DropByTags` | Additional tags normalized with `drop-by:`; affects extent merging/grouping, not automatic deletion. | Queued |
| `IfNotExists` | Existing ingest-by tag conditions, serialized as `ingestIfNotExists`; does not add tags. | Queued |
| `ValidationPolicy` | Optional typed validation options and implications, matching `azkustoingest` enum values and JSON encoding. Nil omits the policy. | Queued, where format/service supports it |
| `CreationTime` | Optional service extent creation-time string; not the source event timestamp. | Queued |
| `ZipPattern` | Optional regex selecting entries from ZIP input. | Queued, where supported |
| `ExtendSchema` | Default false; request schema extension. Requires suitable service permissions. | Queued, where supported |
| `SkipBatching` | Default false; bypass normal batching delay without making ingestion synchronous. | Queued |
| `IgnoreSizeLimit` | Default false; service-side size-limit flag, not an SDK upload limit override. | Queued |

Only format and mapping reference from this struct are used by direct streaming;
source compression is configured separately. Managed ingestion preserves queued
properties for the queued path but does not force that path just because a queued
property is supplied. The SDK forwards service-dependent properties; it cannot
guarantee that every server version/format supports them.

Validation policies use the same typed enum names and numeric values as
`azkustoingest.ValPolicy`, exposed in V2 through `ingestoptions`:

```go
props := &ingestoptions.IngestRequestProperties{
    ValidationPolicy: &ingestoptions.ValidationPolicy{
        ValidationOptions:      ingestoptions.SameNumberOfFields,
        ValidationImplications: ingestoptions.FailIngestion,
    },
}
```

Replace string values such as `"SameNumberOfFields"` and `"FailIngestion"` with
these typed constants. `ValidationOption` defines `VOUnknown` (0),
`SameNumberOfFields` (1), and `IgnoreNonDoubleQuotedFields` (2).
`ValidationImplication` defines `FailIngestion` (0) and `IgnoreFailures` (1).
The queued request's `validationPolicy` remains a JSON-encoded string, but its
contents use numbers: `{"ValidationOptions":1,"ValidationImplications":0}`.
Zero-valued fields are included; use a nil policy to omit validation entirely.
V2 retains the Go field names `ValidationOptions` and `ValidationImplications`;
`azkustoingest.ValPolicy` calls these fields `Options` and `Implications`.

Public deduplication names follow `IfNotExists` and `Tags` in `azkustoingest`.
Use `Tags` (or `WithTags`) with explicit `ingest-by:` prefixes to attach
deduplication tags; there is no separate `IngestByTags` option. `IfNotExists`
(or `WithIfNotExists`) only checks tags and does not attach them.
V2's `IfNotExists(tagsJSON)` convenience option expects **JSON-array text**,
matching the working `azkustoingest` call: ``IfNotExists(`["tag1"]`)``.
It accepts one or multiple keys and parses them into an array. Plain
`IfNotExists("tag1")`, malformed JSON, and non-string entries return a permanent
client error before upload or submission. An empty array (`[]`) clears the check.
Do not include the `ingest-by:` prefix in these keys; include it only in `Tags`.
For example:

```go
resp, err := client.FromFile(ctx, "data.csv",
    azkustoingestv2.Database("mydb"), azkustoingestv2.Table("mytable"),
    azkustoingestv2.Tags([]string{"ingest-by:tag1"}),
    azkustoingestv2.IfNotExists(`["tag1"]`),
)
```

The typed `IngestRequestProperties.IfNotExists` field and builder
`WithIfNotExists` still take `[]string{"tag1"}`, **not JSON-encoded text**.
The DM request property remains **`ingestIfNotExists`**, unchanged.
Replace previous `IngestIfNotExists`/`WithIngestIfNotExists` uses with
`IfNotExists`/`WithIfNotExists`, and replace `IngestByTags`/`WithIngestByTags`
uses with prefixed values in `Tags`/`WithTags`.

Mapping behavior follows `azkustoingest`: queued ingestion accepts inline mappings and
mapping references together and forwards both to the service. Direct streaming
rejects inline mappings and supports mapping references only. Managed ingestion
accepts both, uses only the reference during streaming, and retains both for queued
routing or fallback. The SDK does not guarantee that the service accepts both
mapping options in a queued request.

`IngestionMapping` accepts a nonempty `[]ingestoptions.ColumnMapping` or its JSON
encoding. Each column has `Name` (`columnName`, required), `DataType`
(`columnType`, optional), and `Properties` (`properties`, an optional map of
format-specific string values such as `{"Ordinal":"0"}` or `{"Path":"$.name"}`).
JSON with unknown fields or missing column names is rejected rather than silently
discarding mapping data. Convert `azkustoingest` mapping JSON to this V2 schema.

Or use the builder pattern:

```go
props, err := ingestoptions.NewIngestRequestPropertiesBuilder().
    WithFormat(ingestoptions.FormatJSON).
    WithMappingRef("MyMapping").
    WithSkipBatching(true).
    WithTracking(true).
    WithTags([]string{"ingest-by:unique-tag"}).
    WithIfNotExists([]string{"unique-tag"}).
    Build()
if err != nil {
    log.Fatal(err)
}
resp, err := client.FromReader(ctx, reader,
    azkustoingestv2.Database("mydb"), azkustoingestv2.Table("mytable"),
    azkustoingestv2.RequestProperties(props),
)
```

### Multiple existing blobs

```go
blob1, err := ingestoptions.NewBlobSource(firstBlobURL, ingestoptions.FormatJSON)
if err != nil {
    log.Fatal(err)
}
blob2, err := ingestoptions.NewBlobSource(secondBlobURL, ingestoptions.FormatJSON)
if err != nil {
    log.Fatal(err)
}
resp, err := queuedClient.IngestBlobs(ctx,
    []*ingestoptions.BlobSource{blob1, blob2},
    azkustoingestv2.Database("mydb"), azkustoingestv2.Table("mytable"),
    azkustoingestv2.FlushImmediately(),
    azkustoingestv2.EnableTracking(),
)
```

Batch sources must resolve to one format, have distinct source URLs, and remain
within the advertised maximum. Put compression, size, and source IDs on each
`BlobSource`, not per-call source options; destination and request-property options
are shared. `BlobExactSize` is zero when unknown; `WithBlobSourceID` supplies the UUID.

## Authentication

The SDK accepts a `TokenProvider` function for flexible authentication:

```go
// Static token
azkustoingestv2.WithTokenProvider(func(ctx context.Context) (string, error) {
    return "eyJ0eX...", nil
})

// Azure Identity SDK
import "github.com/Azure/azure-sdk-for-go/sdk/azidentity"

cred, err := azidentity.NewDefaultAzureCredential(nil)
if err != nil {
    log.Fatal(err)
}
azkustoingestv2.WithTokenProvider(func(ctx context.Context) (string, error) {
    token, err := cred.GetToken(ctx, policy.TokenRequestOptions{
        Scopes: []string{"https://kusto.kusto.windows.net/.default"},
    })
    if err != nil {
        return "", err
    }
    return token.Token, nil
})

// Service Principal via azkustodata
import "github.com/Azure/azure-kusto-go/azkustodata"

kcsb := azkustodata.NewConnectionStringBuilder(endpoint).
    WithAadAppKey(clientID, clientSecret, tenantID)
client, err := azkustodata.New(kcsb)
if err != nil {
    log.Fatal(err)
}
defer client.Close()
tkp := client.Auth().TokenProvider
azkustoingestv2.WithTokenProvider(func(ctx context.Context) (string, error) {
    token, _, err := tkp.AcquireToken(ctx)
    return token, err
})
```

### OneLake uploads

Local files and streams are uploaded using the Blob or Data Lake API according
to the selected container's upload method. For OneLake bearer authentication,
pass an Azure Identity credential with
`azkustoingestv2.WithUploadTokenCredential(cred)`. The uploader requests a storage
token separately from the Kusto token supplied by `WithTokenProvider`.
Without an upload credential, the uploader uses the destination's SAS token,
if present, or sends the request without bearer authentication.

`WithHTTPClient` applies to both API and upload requests.

Without an explicit override, Blob chunk uploads and parallel source uploads
retain their default concurrency of **4**, while OneLake/Data Lake chunk uploads
default to **1**. Setting `WithMaxConcurrency(n)` explicitly overrides all these
limits.

The default of **1** is a temporary workaround for a parallel chunk-upload race in
the Azure Data Lake SDK (`github.com/Azure/azure-sdk-for-go/sdk/storage/azdatalake`),
tracked in [Azure/azure-sdk-for-go#28211](https://github.com/Azure/azure-sdk-for-go/issues/28211).
The race remains present in `azdatalake v1.7.1`; upgrading to that version does not
remove the need for this workaround.
Concurrent chunks update a shared byte counter used to calculate the final flush
length. If you see `WARNING: DATA RACE` in `azdatalake/file/chunkwriting.go`, keep
or explicitly set `WithMaxConcurrency(1)`. Higher values remain configurable, but
can reintroduce the race with an affected dependency. Keep the value at **1** for
OneLake/Data Lake uploads until the upstream SDK fix is available and verified.

Azure SDKs retry individual transfer requests. Retrying an entire upload against
another container additionally requires a seekable source; non-seekable sources
return an error rather than retrying with partially consumed data.

## Client Options

Client factories correct endpoint hostnames by default, like `azkustoingest`:
queued clients add `ingest-`, streaming clients remove it, and managed clients
derive both roles from one Engine or DM URL:
`NewManagedStreamingClient(clusterURL, opts...)`. Correction also applies to
optional `WithDMURL` and `WithEngineURL` overrides for custom endpoint roles.
Ports, paths, and query strings are preserved; localhost, IP, and onebox development
endpoints are unchanged. Use `WithoutEndpointCorrection()` to preserve the supplied
URLs exactly; a managed client then uses the same URL for both roles unless
overridden. Required endpoints must be nonblank after options are applied, and
invalid endpoints fail client construction. These options do not disable
trusted-host validation.

Kusto API endpoints are validated against the SDK's trusted-host rules by default.
Localhost and IP endpoints remain supported for development.
For a trusted custom hostname, explicitly opt out with `WithSkipSecurityChecks(true)`.
This option disables hostname trust checks, not TLS certificate verification.

Like `azkustoingest`, queued uploads have **no SDK-enforced size cap**.
Storage/service limits, upload timeouts, and caller cancellation still apply.
Empty input and source read errors still fail ingestion. The request property
`IgnoreSizeLimit` is forwarded to DM unchanged and controls service-side behavior,
not an SDK upload limit.

```go
azkustoingestv2.NewQueuedClient(dmURL,
    azkustoingestv2.WithDefaultDatabase("mydb"),
    azkustoingestv2.WithDefaultTable("mytable"),
    azkustoingestv2.WithTokenProvider(tokenFunc),
    azkustoingestv2.WithMaxConcurrency(1),         // Explicitly serialize Blob/Data Lake chunks and source uploads
    azkustoingestv2.WithConfigRefreshInterval(5*time.Minute),
    azkustoingestv2.WithHTTPClient(customClient),   // Custom HTTP client
)
```

| Client option | Meaning / default |
|---------------|-------------------|
| `WithDefaultDatabase`, `WithDefaultTable` | Optional reusable destinations. Per-call `Database`/`Table` override them without changing the client. |
| `WithTokenProvider` | Callback for fresh Kusto bearer tokens; required for authenticated calls. Never log tokens. |
| `WithUploadTokenCredential` | Separate storage-scoped credential for OneLake uploads; does not replace the Kusto token provider. |
| `WithUploadMethod` | `Default` follows advertised preference/available resources; `Storage` or `Lake` explicitly selects upload type. |
| `WithMaxConcurrency` | Explicitly overrides chunk and parallel source upload concurrency. Without an override: Blob/source default 4; OneLake/Data Lake chunks default 1 for the upstream race workaround. Not a limit on simultaneous calls made by your application. |
| `WithQueuedSubmitRetryPolicy` | Safe queued DM submission retries, including managed fallback. Default two retries (three attempts), ten seconds apart plus jitter; zero retries disables. Does not retry uploads or status polling. |
| `WithConfigRefreshInterval` | Requested configuration refresh interval; default one hour. Advertised resource expiry may require earlier refresh. |
| `WithHTTPClient` | Custom HTTP client/transport for API and upload calls, including instrumentation. |
| `WithDMURL`, `WithEngineURL` | Override an endpoint role; managed clients otherwise derive both roles from their single cluster URL. Normal correction/validation still apply. |
| `WithoutEndpointCorrection` | Preserve supplied engine/DM endpoint roles; trusted-endpoint validation remains enabled. |
| `WithSkipSecurityChecks` | Default false. Disables SDK hostname trust checks for a trusted custom endpoint, not TLS verification. |
| `WithClientDetails` | Override application/user/version tracing metadata. Do not put credentials in tracing metadata. |

## Data Formats

The SDK supports all Kusto ingestion formats:

| Format | Constant |
|--------|----------|
| CSV | `FormatCSV` |
| JSON | `FormatJSON` |
| Multi-line JSON | `FormatMultiJSON` |
| Avro | `FormatAvro` |
| Parquet | `FormatParquet` |
| ORC | `FormatORC` |
| TSV | `FormatTSV` |
| Single JSON | `FormatSingleJSON` |

## Error Handling

The SDK provides typed errors for precise error handling:

```go
resp, err := client.FromFile(ctx, path,
    azkustoingestv2.Database(db), azkustoingestv2.Table(table),
    azkustoingestv2.RequestProperties(props))
if err != nil {
    var sizeErr *ingestoptions.IngestSizeLimitExceededError
    var clientErr *ingestoptions.IngestClientError
    var reqErr *ingestoptions.IngestRequestError

    switch {
    case errors.As(err, &sizeErr):
        fmt.Printf("Data too large: %d > %d\n", sizeErr.ActualSize, sizeErr.MaxAllowedSize)
    case errors.As(err, &reqErr):
        fmt.Printf("Request error (permanent=%v): %s\n", reqErr.IsPermanent, reqErr.ErrorMessage)
    case errors.As(err, &clientErr):
        fmt.Printf("Client error: %s\n", clientErr.Message)
    default:
        fmt.Printf("Unknown error: %v\n", err)
    }
}
```

## Service Configuration

Like Java V2's `ConfigurationClient.getConfigurationDetails()`, Go exposes a
standalone configuration client. Each getter call makes a fresh authenticated
request; caching is separate from this client.

```go
client, err := azkustoingestv2.NewConfigurationClient(
    "https://ingest-mycluster.kusto.windows.net",
    azkustoingestv2.WithTokenProvider(myTokenProvider),
)
if err != nil {
    log.Fatal(err)
}
configuration, err := client.GetConfigurationDetails(ctx)
if err != nil {
    log.Fatal(err)
}
```

Connectors can inspect `configuration.IngestionSettings.PreferredIngestionMethod`
(`Rest`) and `configuration.ContainerSettings.PreferredUploadMethod` (`Lake`),
checking for nil settings, to select an ingestion path. These preferences do not
automatically switch to the Storage Queue submission used by `azkustoingest`.
Upload target paths may contain SAS tokens; do not log the configuration.

## Managed Streaming Behavior

The `ManagedStreamingIngestClient` uses the built-in routing and retry behavior
described below. Custom policy injection and callbacks are not part of the public API.

1. **Size check** — Local files and streams are compressed first when eligible.
   Output above **4 MiB** routes to queued; exactly 4 MiB remains eligible for
   streaming. At most 4 MiB plus one byte of output is retained for selection,
   and queued ingestion preserves that prefix plus the unread remainder.
   Selection can stop before consuming the entire source once that output exceeds
   the threshold. If the output fits, the SDK must read to the end to confirm its
   size, even when the uncompressed input is large.
2. **Streaming attempt** — Sends to engine endpoint
3. **Retry on transient errors** — Retries with backoff
4. **Fallback after transient retries are exhausted** — Routes to queued ingestion

Managed streaming makes up to three total streaming attempts by default. Like
`azkustoingest`, the waits before the second and third attempts are randomized
around one and two seconds respectively, with +/-50% jitter (approximately
0.5-1.5 seconds and 1-3 seconds). Each retry draws fresh randomness, including on
subsequent calls using the same client. This does not add delays to outer storage
uploads.

Permanent streaming errors are returned immediately, without retries or queued
fallback. This includes errors classified as permanent for authorization, schema,
disabled streaming, or payload size. A streaming-specific error category does not
override permanence to force queued fallback. Error classification can differ from
`azkustoingest`; do not assume identical retry or fallback behavior for the same failure.
Caller cancellation or an expired context deadline also stops the call without
queued fallback.

Examples of permanent streaming errors, unless the service explicitly marks
them non-permanent in its OneAPI `@permanent` field:

| HTTP status | Example | Managed streaming behavior |
|-------------|---------|----------------------------|
| 400 | Invalid mapping/schema or streaming ingestion disabled | Return the error; no retry or queued fallback. |
| 401 | Invalid or expired authentication token rejected by the service | Return the error; no retry or queued fallback. |
| 403 | Caller lacks permission to ingest | Return the error; no retry or queued fallback. |
| 413 | Streaming request payload is too large | Return the error; no retry or queued fallback. |

An explicit `@permanent: true` also stops retries for responses such as HTTP 429
or 503. These rules describe error handling after a streaming request, not the
size-based queued routing performed before that request.

These failures do not cause subsequent requests to bypass streaming. Transient
failures and queued fallback also do not create a cooldown: each new call starts
with streaming unless its own size selects queued ingestion, matching `azkustoingest`.
Size-based routing before streaming is unchanged.

The 4-MiB default matches the post-compression local-source selection in
`azkustoingest`; it does not change direct streaming's size handling.
Already-compressed input is not compressed again, and `DontCompress` compares
uncompressed bytes. Streaming retries and queued fallback reuse the prepared
output without double compression. Source ownership and empty-input/read-error
validation still apply.

Managed blob-URI routing also matches the size estimate in `azkustoingest`.
Gzip/ZIP blobs above **4 MiB** route directly to queued ingestion; uncompressed blob sizes are
divided by **11** before comparison. `BlobExactSize`, when supplied, is the
physical blob size, not an estimated raw size. Otherwise Azure Blob properties
are fetched using the URI's SAS or shared key and the configured HTTP transport,
without Kusto bearer authentication. Property-fetch failures are returned rather
than silently attempting streaming. Non-Azure and `managed_identity=`/`token=`
URIs remain streaming-eligible when their size is unknown, as in `azkustoingest`.
Blob compression is inferred from the URI path (`.gz`, `.gzip`, `.zip`), unless
overridden by `CompressionType` on `FromFile` (or `WithBlobCompression` on a
`BlobSource`).

Each queued blob/OneLake upload has a **one-hour timeout**. This limits one upload,
not the client's lifetime: a long-lived client can make repeated uploads during a
16-hour soak. An earlier caller-context deadline still takes precedence.

## Running Tests

```bash
# Unit tests (no cluster needed, even if E2E variables are set)
cd azkustoingestv2 && go test -short ./... -count=1
```

The E2E tests in `test/etoe` cover queued, direct streaming, and managed
streaming. The managed test includes streaming success and queued fallback after
exhausting streaming retries. The fallback case injects HTTP 503 responses only
for streaming POSTs; configuration, blob upload, queued submission, and querying
the ingested rows still use the real service.

Reusable E2E-only helpers in `test/e2ehelpers` handle authentication, table
creation, verified deletion, and REST management/query calls. They check HTTP,
service, and partial-query failures without depending on `azkustodata`.

Set `ENGINE_CONNECTION_STRING` to the engine URL and `TEST_DATABASE` to an existing
test database. Authentication uses Azure CLI by default, or
`AZURE_CLIENT_ID`/`AZURE_CLIENT_SECRET`/`AZURE_TENANT_ID`, or `KUSTO_ACCESS_TOKEN`.
Optionally set `DM_CONNECTION_STRING` to override the ingestion endpoint.
The cluster must support the V2 ingestion APIs and streaming ingestion. The
identity must be able to create/drop tables, change their streaming policy,
ingest, and query. Each scenario creates a uniquely named table, verifies all
three CSV rows and the selected ingestion route, and drops its table on cleanup.
Without endpoint/database configuration, the E2E tests skip.

```bash
# From azkustoingestv2, with the environment above configured
go test ./test/etoe -v -count=1 -timeout 10m
```

## Samples

See the [`samples/`](./samples/) directory for complete working examples:
- [`samples/streaming/`](./samples/streaming/streaming_ingest.go) — Streaming ingestion from file and stream
- [`samples/queued/`](./samples/queued/queued_ingest.go) — Queued ingestion from blob with status tracking
- [`samples/managed/`](./samples/managed/managed_streaming.go) — Managed streaming with automatic fallback
