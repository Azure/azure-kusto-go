# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).


## [Unreleased]

### Fixed

- Ingestion with gzip compression now returns the error from the source reader, instead of ending the compressed stream normally and accepting partial data.
- Failed queued and streaming ingestion uploads now wrap the underlying error (including a source reader error) instead of returning only a message. A source read error in a stream or compressed file upload is returned without retrying on another container, a source error that wraps `io.EOF` is no longer taken as the end of the data, a seekable source is not rewound until the previous gzip producer has stopped reading it (the upload is not retried if that takes more than 10 seconds) and is no longer rewound after the last attempt, and failed uploads (including managed ingestion) no longer leave gzip producer goroutines blocked. For streaming ingestion the wrapping is in `azkustodata`: release it before bumping it in `azkustoingest`.

## [1.3.0] - 2026-12-29

### Added

- `azkustoingest.WithGzipProvider(azkustoingest.GzipKlauspost)` opts queued, streaming, and managed ingestion clients into klauspost gzip compression (https://github.com/klauspost/compress). Standard-library gzip remains the default.

### Fixed

- `TrustedEndpoints.SetOverridePolicy` now takes precedence over the well-known Kusto endpoints.
- Cluster URIs containing user info are now rejected.
- Endpoints that can't be trusted from their host name are now rejected before the auth metadata request. Added `TrustedEndpoints.ValidateTrustedEndpointLazy`.
- An HTTP client passed to `WithHttpClient` no longer follows redirects unless it sets its own `CheckRedirect`. The client passed in is not modified.
- `NewConnectionStringBuilder` keeps everything after the first `=` in a value. An application key, password or token containing `=` was silently truncated, so authentication failed.
- Query and management request bodies are no longer built in a pooled buffer. `http.Client.Do` can return before the transport has finished sending the body (an early response, an error, a cancelled context), and the buffer, already back in the pool, could be reset and refilled by the next request while still being sent: a data race that could send one request with another's body.
- Streaming ingestion now rejects database and table names that are empty, `.`, `..`, or contain `/` or `\`, instead of building a request URL with a different path. The payload is closed when a request is rejected before it is sent. `azkustoingest` streaming and managed ingestion check the names before opening, reading or compressing the payload; empty names, names containing `/` or `\`, and malformed percent escapes are rejected. Managed ingestion sends `.`/`..` names to queued ingestion instead of streaming. These early checks also apply with the `azkustodata` version currently required by `azkustoingest`. Release `azkustodata` before bumping it in `azkustoingest`.
- KQL string literals and query parameters now escape characters outside the Basic Multilingual Plane (such as emoji) with the eight-digit `\U` form, instead of a `\u` escape that decoded to a different string.
- Null values added as query parameters or through the KQL builder are now written as typed null literals (such as `dynamic(null)` or `int(null)`). A null `Dynamic` was written as an empty `dynamic()`, and the other null types caused a panic.
- KQL builders and query parameters now format negative timespans with a single leading sign and preserve the day component.
- Closing an iterative dataset now cancels the query request made by `Client.IterativeQuery`, so a read that is blocked on the response body is interrupted and the body is closed. `Close()` starts the cancellation and does not wait for cleanup. Callers of `NewIterativeDataset` remain responsible for interrupting blocked reads on their own reader, and for closing it if construction fails (#364).
- `Client.QueryToJson` now closes the response body after reading it.
- Timespan values longer than a `time.Duration` can hold (about 292 years) now return a parse error. They used to wrap silently to a wrong duration.
- A query that failed part way through no longer ends as if it had completed. When the context was cancelled or timed out, `Client.Query` and `Client.IterativeQuery` could sometimes return partial or empty results with no error, and a broken response stream could end a table's `Rows()` channel without an error; these cases now return the error. A `V2TableCapacity` or `V2RowCapacity` of 0 is now treated as 1, since a capacity of 0 could deadlock on a failed stream (#394).
- When managed ingestion falls back to queued ingestion after compressing the data itself (the data is too large to stream, or streaming failed), the uploaded blob is now named `.gz`. It used to be named after the data format (such as `.csv`) although it held gzip data.


## [1.2.4] - 2026-11-26

### Added

- Added trusted HTTPS monitoring proxy hostnames for Bleu, Delos, and Singapore; Fabric endpoint suffixes for Bleu, Delos, and US Government; and monitoring proxy suffixes for Public, US Government, and China clouds. All existing trusted endpoints and authentication behavior are preserved (#383).
- Added the `.securitycenter.windows.us` trusted endpoint suffix for US Government (#354).
- Added Azure Pipelines validation for both SDK modules, including credential-free builds for fork pull requests, authenticated E2E tests for non-fork runs, and published test and coverage reports with URL query-string redaction (#362, #365).

### Changed

- [BREAKING] Raised the minimum Go version from 1.24 to 1.25 for both SDK modules and the quickstart.
- Updated transitive dependencies `golang.org/x/sys` to v0.45.0 and `golang.org/x/text` to v0.37.0.
- Updated GitHub Actions dependencies used by CodeQL analysis and release workflows (#367).
- Replaced external-service-dependent HTTP error and redirect E2E tests with local HTTP fixtures (#369).
- Corrected value package documentation to describe `GetValue()`, pointer-backed nullability, and non-nullable Kusto strings instead of the obsolete `.Value` and `.Valid` fields (#368).

### Fixed

- Streaming query datasets now report frame read errors between tables and after table completion instead of silently treating incomplete responses as successful (#363).
- Fixed ingestion error formatting in the quickstart (#352).

### Security

- Updated `golang.org/x/net` to v0.55.0 across both SDK modules and the quickstart (#342, #343, #344).
- Updated `golang.org/x/crypto` to v0.52.0 across both SDK modules and the quickstart (#345, #346, #347).

## [1.2.3] - 2026-11-03

### Security

- Trusted-endpoint validation errors are no longer ignored. Requests (query, management, and streaming ingestion) to an endpoint that is not a trusted Kusto host, or whose auth metadata cannot be retrieved, now fail before any authentication token is acquired or sent.
- The token provider now also validates that the endpoint it reads auth metadata (token audience and authority) from is a trusted Kusto host, so an untrusted server can never choose the token audience.

### Fixed

- Trusted-endpoint validation now ignores the port in the endpoint URL (e.g. `https://mycluster.kusto.windows.net:443`).
- IPv6 zone identifiers (`%25...`) in the endpoint URL are no longer treated as part of the hostname during trusted-endpoint validation.
- Endpoint validation now honors the request context, closes the request body when the request is not sent, and keeps transient auth-metadata failures retryable.
- Compressed (gzip/deflate) responses now always close the underlying HTTP body, even if closing the decompressor fails (#349).


## [1.2.2] - 2026-04-22

### Fixed

- Fixed queued compression metadata handling: `GenBlobName` no longer incorrectly overrides blob extension, and compression discovery now respects `Source.CompressionType` configuration before falling back to file extension detection
- Fixed `EstimateRawDataSize` not applying compression factor for GZIP sources

### Changed

- Upgraded MSAL Go (`microsoft-authentication-library-for-go`) to v1.7.1 for sovereign cloud support


## [1.2.1] - 2026-02-24


### Fixed

- Fixed panic when converting string values to named string types (e.g. `type myString string`) via `Convert` - by @noamcohen97

## [1.2.0] - 2025-12-28

### Added

- `result.Wait()` is now configurable: the polling interval and delay can be set using the options parameter - by
  @noamcohen97

### Fixed

- Better error reporting on various failures – by @noamcohen97
- Fixed issues with retries - by @noamcohen97
- Fixed race conditions in ingestion clients, and improved error quality – by @noamcohen97

## [1.1.0] - 2025-07-15

### Added
- `WithHttpClient` option support for all ingest client types (`New`, `NewStreaming`, `NewManaged`) to enable custom HTTP client configuration and instrumentation such as OpenTelemetry

## [1.0.3] - 2025-05-18

### Fixed
- Quoted empty strings correctly

## [1.0.2] - 2025-04-28
### Fixed
- Fix JSON marshaling for tags in ingestion properties - by @noamcohen97
- Change Wait method to return a receive-only channel - by @noamcohen97
- Updated deps and fixed typos

## [1.0.1] - 2025-03-12
### Fixed
- `ToDeclarationString` is now deterministic.

## [1.0.0] - 2025-02-19

### Changed
- [BREAKING] The minimal go version is now 1.22
- [BREAKING]  Split the main module into two packages:
  - azkustodata - contains querying, management APIs.
  - azkustoingest - contains ingestion in all its forms.
- [BREAKING]  New API for querying, see MIGRATION.md for more details.
- [BREAKING]  Constructing ingest clients is now done using a KustoConnectionStringBuilder, and not a client struct.
- [BREAKING]  Changes in the kusto type system:
  - Kusto values will now return a pointer when they are nullable. This applies to all types except for string.
  - Decimal values are now represented as `decimal.Decimal` instead of `string`. This is to maintain efficiency and ease of use.
- [BREAKING] Aligned KCSB (Kusto Connection String Builder) parsing with other SDKS:
  - Removed keywords `InteractiveLogin` and `RedirectURL`
  - Keywords are now case-insensitive, and ignore spaces.
  - Added `GetConnectionString(includeSecrets bool)` method to KCSB, to get a canonical connection string, with or without secrets.
  - the `WithApplicationCertificate` on `KustoConnectionStringBuilder` was removed as it was ambiguous and not implemented correctly. Instead there are two new methods:
    - `WithAppCertificatePath` - Receives the path to the certificate file.
    - `WithAppCertificateBytes` - Receives the certificate bytes in-memory.  
      Both methods accept an optional password for the certificate.
  - `WithUserManagedIdentity` has been removed in favor of more specific functions:
    - `WithUserAssignedIdentityClientId` - Receives the MSI client id
    - `WithUserAssignedIdentityResourceId` - Receives the MSI resource id
- [BREAKING] The Dynamic type now returns a []byte of json, it's up to the user to marshall it to the desired type. It can also be null.
- [BREAKING] ManagedStreamingClient constructor now only requires the query endpoint, and will infer the ingest endpoint from it. If you want to use a different endpoint, use the `azkustoingest.WithCustomIngestConnectionString()` option.
- [BREAKING] Removed the old deprecated Stream() method on queued ingest client, instead use azkustoingest.NewStreaming() or azkustoingest.NewManaged() for proper streaming ingest client.
- [BREAKING] Removed `QueryIngestion()` option for Query client. If you want to perform commands against the dm, create a query client with the "ingest-" endpoint.

  
# Added
- Added autocorrection for endpoints for ingest clients. When creating a client, the "ingest-" will be added or removed as needed. To avoid this behavior, use the `azkustoingest.WithoutEndpointCorrection()` option.
- Passing a default database and table for ingestion is not necessary anymore, and can be done using Options.
   ```go
   // before:
  	queryClient := kusto.New("https://ingest-somecluster.kusto.windows.net")
    client := ingest.New(quetryClient, "some-db", "some-table")
  
    // after:
    client := azkustoingest.New("https://ingest-somecluster.kusto.windows.net", azkustoingest.WithDefaultDatabase("someDb"), azkustoingest.WithDefaultTable("someTable"))
  ```


## [1.0.0-preview-5] - 2024-09-09

### Fixed
- Proper parsing of booleans for rare cases where the values are returned as integers.
- Reverted new json library to the default one, as it was causing issues with edge cases.

## [1.0.0-preview-4] - 2024-08-27
### Changed
- the `WithApplicationCertificate` on `KustoConnectionStringBuilder` was removed as it was ambiguous and not implemented correctly. Instead there are two new methods:
  - `WithAppCertificatePath` - Receives the path to the certificate file.
  - `WithAppCertificateBytes` - Receives the certificate bytes in-memory.  
    Both methods accept an optional password for the certificate.
- `WithUserManagedIdentity` has been deprecated in favor of more specific functions:
  - `WithUserAssignedIdentityClientId` - Receives the MSI client id
  - `WithUserAssignedIdentityResourceId` - Receives the MSI resource id
- `WithUserManagedIdentity` has been deprecated in favor of more specific functions:
  - `WithUserAssignedIdentityClientId` - Receives the MSI client id
  - `WithUserAssignedIdentityResourceId` - Receives the MSI resource id
- V2FrameCapacity was renamed to V2IoCapacity to better reflect its purpose.
- V2FragmentCapacity was renamed to V2TableCapacity to better reflect its purpose.
- Removed `Skip` option from `IterativeTable`, as the usecase for it was not clear.
- Better defaults for buffer sizes.

### Fixed
- Fixed Mapping Kind not working correctly with certain formats.
- Fixed plenty of sync issues.
- Reduced allocations.

### Security
- Use the new azqueue library.
- Various dependency updates.

## [1.0.0-preview-3] - 2024-06-05
### Added
- Row and fragment capacity options to iterative dataset creation.
- Added RawV2 method for manual parsing.
### Changed
- Changed frame defaults to be more reasonable

## [1.0.0-preview-2] - 2024-04-01
### Changed
- [BREAKING] The Dynamic type now returns a []byte of json, it's up to the user to marshall it to the desired type. It can also be null.
- E2E tests now avoid creating tables when possible.
### Added
- Methods for getting a guid value (were missing).
- Support obscure column aliases.
### Fixed
- Fixed a panic when using the xByY methods on a null value.
- Fixed race in closing the client.
- Fixed special float values not being parsed correctly.

## [1.0.0-preview] - 2024-03-11

### Added
- [BREAKING] The minimal go version is now 1.22
- [BREAKING] [MAJOR] Split the main module into two packages:
    - azkustodata - contains querying, management APIs.
    - azkustoingest - contains ingestion in all its forms.
- [BREAKING] [MAJOR] New API for querying, see MIGRATION.md for more details.
- [BREAKING] [MAJOR] Constructing ingest clients is now done using a KustoConnectionStringBuilder, and not a client struct.
- [BREAKING] [MAJOR] Changes in the kusto type system:
    - Kusto values will now return a pointer when they are nullable. This applies to all types except for string.
    - Decimal values are now represented as `decimal.Decimal` instead of `string`. This is to maintain efficiency and ease of use.
- In addition, passing a default database and table for ingestion is not necessary anymore, and can be done using Options.
   ```go
   // before:
  	queryClient := kusto.New("https://ingest-somecluster.kusto.windows.net")
    client := ingest.New(quetryClient, "some-db", "some-table")
  
    // after:
    client := azkustoingest.New("https://ingest-somecluster.kusto.windows.net", azkustoingest.WithDefaultDatabase("someDb"), azkustoingest.WithDefaultTable("someTable"))
  ```
- Added autocorrection for endpoints for ingest clients. When creating a client, the "ingest-" will be added or removed as needed. To avoid this behavior, use the `azkustoingest.WithoutEndpointCorrection()` option.
- ManagedStreamingClient constructor now only requires the query endpoint, and will infer the ingest endpoint from it. If you want to use a different endpoint, use the `azkustoingest.WithCustomIngestConnectionString()` option.
- Removed the old deprecated Stream() method on queued ingest client, instead use azkustoingest.NewStreaming() or azkustoingest.NewManaged() for proper streaming ingest client.
- Removed `QueryIngestion()` option for Query client. If you want to perform commands against the dm, create a query client with the "ingest-" endpoint.


## [0.15.1] - 2024-03-04

### Changed

- Binary data formats are no longer compressed, as it is inefficient.

### Fixed

- Type aliases for int32 now work correctly when converting.



## [0.15.0] - 2023-12-04

### Changed (BREAKING)
- Queries are no longer progressive by default.
- `ResultsProgressiveDisable()` has been removed.
- Use `ResultsProgressiveEnabled()` to enable progressive queries.

### Added
- Add file options: RawDataSize, CompressionType
- New package ingest/ingestoptions now contains Compression properties (in the future will hold DataFormat)

### Fixed

- String quoting in default value of query parameters

## [0.14.2] - 2023-11-08

### Fixed

-  Size used for RawDataSize taken from gzip reader was of the gzip size and not the original reader size

## [0.14.1] - 2023-09-27

### Added
- Support new playfab domain


### Fixed

- Fixed deadlock when having high number of concurrent queries
- Fixed wrong endpoint error not triggering

## [0.14.0] - 2023-08-10

### Added

- Support streaming for blob, for Managed client as well.
- Support more urls for kusto, including http and port.

### Fixed

* Fixed wrong context deadline setting
* Fixed accepting empty url.


## [0.13.1] - 2023-05-24

### Changed

- Modified `once.go` to reset `sync.Once` instance when an error occurs

## [0.13.0] - 2023-05-09

### Added

- `ServerTimeout` Query Option
    - The timeout to the server will be set to the value of this option, or to none if `RequestNoTimeout` is set to
      true.
    - If it is not provided, the timeout will be set by the context (the old behaviour).
    - If a context timeout is not provided, it will fall back to a default value by the type of request.
- Support for `IgnoreFirstRecord` ingestion option

### Changed

- `MgmtOption` is deprecated. From now on both `Query` and `Mgmt` accept `QueryOption`, `MgmtOption` will remain as an
  alias until the next version.

### Fixed

- `AttachPolicyClientOptions` method fixed by @JorTurFer

### Removed

- `AllowWrite` has been a no-op for a while. It is now finally removed.

### Security

## [0.12.1] - 2023-05-01

### Fixed

* Fixed parsing of errors in queries

## [0.12.0] - 2023-05-01

### Added

* Added kql.Builder struct for safe building of KQL statements from variables without use of 'Unsafe' mode.
    * Simpler handling of query parameters using kql.Parameters struct.
    * All of the docs and examples have been updated to use it
    * [DEPRECATED] The old query builder
* Added Quickstart app
* TokenCredential support for authentication.

### Security

* No redirects are allowed by default.

### Fixed

* Replace non-ascii characters in headers to be in line with the service.
* DefaultCredential now uses the same HTTP client as the rest of the SDK.

## [0.11.3] - 2023-03-20

### Added

* Support for new trident url

## [0.11.2] - 2023-03-14

### Fixed

* Fixed Queue Uri not being correct for different clouds

## [0.11.1] - 2023-03-01

### Changed

* Bumped azblob to 1.0.0

### Fixed

* Fixed Storage Uri not being correct for different clouds

### Security

* Bump golang.org/x/net from 0.4.0 to 0.7.0

## [0.11.0] - 2023-02-14

### Changed

- [BREAKING] Add validation for trusted endpoints by @ohadbitt
- Send http headers under the new unified format

### Fixed

- Internal Refactoring

## [0.10.2] - 2022-12-26

### Fixed

- Issue with managed identity parameters

## [0.10.1] - 2022-12-14

### Fixed

- Issue with queued ingestion to other clouds

## [0.10.0] - 2022-12-11

### Changed

- [BREAKING] The minimal go version is now 1.19
- [BREAKING] Moving to a connection-string based approach to creating and authenticating clients.

### Added

- Implicit cloud detection.
- All of our operations now share the same HTTP client inside the kusto client object.

### Fixed

- Various goroutine leaks.
- Fetching ingestion resources is now done more consistently.
- Removed the header caching mechanism from streaming ingestion.

## [0.9.2] - 2022-12-01

### Fixed

- Default values for parameters not parsing correctly
- Goroutine leak when streaming ingestion fails
- Leaks in tests
-

## [0.9.1] - 2022-11-20

### Changed

- Setting a mapping now implies the ingestion format

### Fixed

- Possible context race
- Json parsing errors now display the failed json string

## [0.9.0] - 2022-11-09

### Changed

- Deprecate AllowWrite - now it is the default like in other SDKs.
- Remove mutex from query client. Now queries can run in parallel, achieving much better performance.

### Fixed

- Column.Type assignment. Was using string, now using types. by @jesseward
- Lint and test fixes

## [0.8.1] - 2022-09-21

### Added

- `Application` and `User` as `ClientRequestProperties` to set the `x-ms-app` and `x-ms-user` headers, and the matching
  fields in `.show queries`.

## [0.8.0] - 2022-09-05

### Added

- All missing client request properties, and the ability to use custom ones using `CustomQueryOption`
- The option to not parse the response when querying, but to receive the json directly - `QueryToJson`

### Changed

- Various lint fixes and code improvements

## [0.7.0] - 2022-05-08

### Added

- Make clients closeable
- Support port in http host
- Retry mechanism for throttled requests
- Custom http options for all clients

## [0.6.0] - 2022-04-12

### Deprecated

* `Ingestion.Stream` has been deprecated in favor of dedicated streaming clients - `ingest.Streaming`
  and `ingest.Managed`.
* `RowIterator.Next` and `RowIterator.Do` are now deprecated and replaced by `RowIterator.NextRowOrError`
  and `RowIterator.DoOnRowOrError`.

### Fixed

* RowIterator.Next and RowIterator.Do will return the first error they encounter, including in-line errors or partials
  successes and finish.
