# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed
- data: an authenticated client could send its bearer token over plain `http://` to a non-loopback host. `HttpRequestBuilder.build()` blocks this, but `ClientImpl` called it before the token was attached, so the check never saw the token. Requests are now built after the token is attached (queries, management commands, streaming queries and streaming ingestion), and an authenticated client rejects a non-loopback `http://` endpoint before sending any request or acquiring a token. Clients without credentials, such as a local emulator, can still use `http://`. The loopback check in `HttpRequestBuilder` now recognizes `localhost`, `127.x.x.x` and `::1`; it previously never matched.
- data: `ClientImpl` checks that the endpoint is trusted for at least one known cloud before requesting cluster metadata, so an untrusted host no longer receives the unauthenticated metadata request. The cloud-specific check still runs once the metadata (and so the login endpoint) is known. `KustoTrustedEndpoints.validateTrustedEndpoint(String)` applies the same check before fetching metadata. Both honour `enableWellKnownKustoEndpointsValidation`, `setOverridePolicy` and `addTrustedHosts`.
- data: the `KustoServiceResourceId` in cluster metadata, which sets the token scope, is now validated before a token is requested. The value checked is the one the scope is built from, after the `.kusto.` to `.kustomfa.` rewrite when MFA is required (see `CloudInfo.getEffectiveKustoServiceResourceId()`). It must be a well-known Kusto host for the metadata's login endpoint, the cluster host itself, a host trusted through `setOverridePolicy` or `addTrustedHosts`, or a loopback address. A blank value is ignored as before. The check applies only to authentication methods that derive the scope from the metadata; a fixed access token or a token callback is unaffected. When `enableWellKnownKustoEndpointsValidation` is false a warning is logged instead.
- data: empty cluster metadata now fails the request instead of marking the endpoint as validated without checking it.
- data: when a streaming query follows a redirect (`client_max_redirect_count`, off by default), the request keeps its token only if the redirect target is trusted for a known cloud and, when the original request used `https://`, the target also uses `https://` (including loopback targets); otherwise the query fails with `KustoClientInvalidConnectionStringException`. Streaming queries now report client-side errors (`DataClientException`) as is instead of wrapping them in a `DataServiceException`.
- data: `ClientImpl` skips authentication only for an `http://` URL whose host is exactly `localhost`. It previously matched any URL starting with `http://localhost`, such as `http://localhost.example.com`, and silently dropped the configured credentials.
- data: `UriUtils.isLocalAddress` accepts a `127.` address only if it is a valid IPv4 literal (four octets, each 0-255); values such as `127.1.2.3.4` or `127.0.0.999` are no longer treated as loopback. `localhost` is now matched case-insensitively, so `http://LOCALHOST` is treated the same as `http://localhost`.

### Added
- data: `KustoTrustedEndpoints.validateTrustedEndpointForAnyCloud(String)`, `KustoTrustedEndpoints.validateKustoServiceResourceId(String, String, String)` and `CloudInfo.getEffectiveKustoServiceResourceId()`.

## [8.0.5] - 2026-12-23

### Fixed
- data: endpoint trust checks now use the same host parsed by `java.net.URL`, which supports local underscore hostnames such as `kusto_emulator` and does not treat a trusted-looking path suffix as the hostname. Endpoints with user info (`user@host`) or malformed numeric hosts are rejected. `ClientImpl` rejects endpoints with no unambiguous request host before fetching metadata. `KustoTrustedEndpoints.validateTrustedEndpoint` still accepts a bare `host` or `host:port` without a scheme.
- ingest-v2: endpoint trust checks now use the host parsed by Ktor, including local underscore hostnames when validation is disabled or the host is explicitly trusted. Endpoints with user info or malformed numeric hosts are rejected. `skipSecurityChecks()` skips trust policy, not hostname validation. Base client validation uses the original constructor arguments, so subclass property overrides cannot bypass it. `KustoTrustedEndpoints.validateTrustedEndpoint` still accepts a bare `host` or `host:port` without a scheme.

### Changed
- ingest-v2: version bumped to `0.0.4-beta`.

## [8.0.4] - 2026-12-18

### Added
- data: `.securitycenter.windows.us` is now an allowed Kusto suffix for the US Government login (`login.microsoftonline.us`).

### Fixed
- ingest-v2: queued ingestion now retries submitting the request to the Data Management service (default: 3 attempts, 10 seconds apart, plus up to 1 second of jitter; `Retry-After` is honoured up to 60 seconds). A policy you pass in is used as given, without added jitter. Only failures where the request was not accepted are retried: the connection could not be opened, HTTP 429, or a service error marked `@permanent: false`. Each retry resends the same request, so blobs are not uploaded again. Configure the retries with `withQueuedSubmitRetryPolicy(...)` on `QueuedIngestClientBuilder` or `ManagedStreamingIngestClientBuilder`, or pass `NoRetryPolicy` to turn them off.
- ingest-v2: a failed blob upload was retried with the same, already read stream, so the retry could upload only the rest of the data (often nothing) and report success; the data was lost without an error. Now an upload is retried only if the failed attempt had not started reading the stream. Otherwise it throws `IngestException` (`isPermanent = false`); retry it with a new source.
- ingest-v2: managed streaming retried a file or stream source with the stream already read by the failed attempt (a file stream cannot be rewound), so a retry, and the fallback to queued ingestion, sent no data. It now reads the data into memory once before streaming it (streaming already read it all into memory) and sends that copy, so each retry and the fallback send all of it. The copy is released when the call ends, and the source gets its own stream back, read to the end as before; a `StreamSource` with `leaveOpen = true` can be rewound and reused.
- ingest-v2: managed streaming resent the data, or fell back to queued ingestion, after a streaming request failed with an I/O error once the connection was open (for example a connection reset or a read timeout), or with a 5xx status without the service's `@permanent` flag (for example a 502 or 504 from a gateway). The service may already have ingested the data, so it could be ingested twice. Such a failure now throws `IngestOutcomeUnknownException` and is neither retried nor sent to queued ingestion; check the table before resending. The `ManagedStreamingPolicy.streamingErrorCallback` is told about it (`UNKNOWN_ERRORS`); if the callback throws, its error is logged and the `IngestOutcomeUnknownException` is still thrown. A failure to open the connection or to get a token is retried as before. A `streamingSuccessCallback` that throws no longer causes the ingested data to be sent again; the error is logged and the result returned.
- ingest-v2: uploading a local source that is compressed on the fly (for example CSV or JSON without compression) hung when the compressed data was larger than 1 MiB, because compression had to finish before the upload started reading it. Both now run together. If the upload fails, compression is stopped instead of waiting forever.
- ingest-v2: in `IngestRetryPolicy.runWithRetry`, an `onError`, `shouldRetry` or `tracer` callback that threw while handling an `IngestOutcomeUnknownException` replaced that error, so an outer retry could resend data that was already accepted. The outcome-unknown error is now thrown, with the callback's error attached as a suppressed exception (SAS removed).
- ingest-v2: `CustomRetryPolicy` skipped its first interval, so it retried one time fewer than configured (and never with a single interval). It now retries once per interval: retry 1 waits the first interval. By default, managed streaming therefore retries up to 3 times with its documented 1, 2 and 4 second delays (plus jitter) before falling back to queued, instead of 2 times at 2 and 4 seconds. `IngestRetryPolicy.moveNext` counts retries from 1; `CustomRetryPolicy.moveNext(0u)` now throws `IllegalArgumentException`, as `SimpleRetryPolicy` already did.

### Changed
- ingest-v2: version bumped to `0.0.3-beta`.
- ingest-v2: a failed queued submit now sets `IngestException.isPermanent` from the service's `@permanent` flag. Before, it was always `true`. Service errors marked transient throw `IngestServiceException`. Without the flag, 429 is treated as not permanent, a 5xx as an unknown outcome (see below), and every other status (including a bare 404 "endpoint not found") as permanent. `failureCode` holds the HTTP status, and the message includes the raw error body (SAS removed, cut to 4096 characters).
- ingest-v2: when a queued submit may have reached the service but its result is not known, it now throws the new `IngestOutcomeUnknownException` (a subclass of `IngestException`, with `isPermanent = true`). This covers a network failure after sending (for example a read timeout, also when wrapped in another exception), a 5xx without the service's `@permanent` flag, and an unreadable success response. Do not resubmit it automatically: the data may already be queued and would be ingested twice. Check the table first. The message ends with the operation id if the service returned one, otherwise `OperationId unknown`. A failure while getting a token (bearer or S2S) is not treated this way, because the request was not sent; it is thrown unchanged and not retried, even if it wraps a refused connection. `IngestRetryPolicy.runWithRetry` treats this exception (also when wrapped, for example by `future.get()`, attached as a suppressed exception, or after Java serialization) as permanent and does not run the action again, even if its `shouldRetry` callback asks to retry. It also no longer retries a `CancellationException`, also when wrapped (including a `withTimeout` timeout inside the action), because the request may already have been accepted.
- ingest-v2: the error for a connection that could not be opened during a queued submit no longer names the DM URL; it now includes the underlying error message (SAS removed).
- ingest-v2: `KustoBaseApiClient.api` is now `open`.
- ingest-v2: the connect timeout for Kusto API calls is now 30 seconds (was 60), below the 60-second request timeout. With equal values a stalled connection could be reported as a request timeout, so a queued submit that was never sent was not retried.
## [8.0.3] - 2026-12-08

### Fixed
- ingest-v2: SAS tokens are removed from log messages and from exception and cause messages, including when exceptions are serialized (covers JSON-escaped and URL-encoded forms).

### Changed
- ingest-v2: version bumped to `0.0.2-beta`.
- ingest-v2: text fields of `IngestException` and its subclasses hold redacted text.
- ingest-v2: a queued submit whose response body cannot be decoded now throws `IngestException` instead of the raw decoding error. If the outcome is unknown, its message ends with `OperationId unknown`; `OperationId N/A` now means the service answered with no operation id.

## [8.0.2] - 2026-11-26

### Fixed
- Added trusted Fabric Kusto endpoint suffixes for Bleu (`.kusto.fabric.sovcloud-api.fr`) and Delos (`.kusto.fabric.sovcloud-api.de`).
- Removed the misleading missing-raw-data-size warning during queued blob ingestion. Known sizes are still sent to the ingestion service.
- Retained an upload-specific warning if an SDK-created blob unexpectedly loses its known size.

## [8.0.1] - 2026-04-28

### Fixed
- Fixed double-application of the 30-second client grace period on every request.
  In v7.0.6 a 30s grace was added in `ClientImpl.determineTimeout`, but `BaseClient.getContextTimeout`
  was already adding the same 30s buffer (`EXTRA_TIMEOUT_FOR_CLIENT_SIDE`). The effective HTTP-client
  timeout was `serverTimeout + 60s`; it is now restored to `serverTimeout + 30s`.

## [8.0.0] - 2026-02-04

### Changed
- **[BREAKING] Minimum Java version requirement updated to Java 11.** Previous versions supported Java 8. 
  Starting with version 8.0.0, Java 11 or later is required to use this SDK.

### Added
- New `ingest-v2` module (0.0.1-beta) — next-generation ingestion library written in Kotlin. Uses Ktor + 
  coroutines instead of Apache HttpClient + Reactor. Supports queued, streaming, and managed streaming 
  ingestion with builder pattern. Includes OpenAPI-generated API models and Private Link support for 
  EventHouse on Fabric.

## [7.0.6] - 2026-03-11

### Fixed
- Fixed `servertimeout` option being overriden from timespan string to numeric long value when reusing `ClientRequestProperties` across queries.

## [7.0.5] - 2025-12-24

### Fixed
- Remove vavr and resilience4j dependencies
- Removed related methods in Utils, which should have never been public.

## [7.0.4] - 2025-11-26

### Fixed
- Support Delos and Gov SG clouds

## [7.0.3] - 2025-09-16

### Fixed
- Added type safe conversion of Id to UUID where response from TableEntity is a string on IngestionStatus.

## [7.0.2] - 2025-07-24

### Fixed
- Response decoding where multibyte UTF-8 characters were incorrectly decoded when processing large or chunked HTTP 
  responses, resulting in data corruption.

## [7.0.1] - 2025-07-20

### Added
- Updated kusto endpoints

## [7.0.0] - 2025-07-13

### Changed
- Remove dependency on commons lang.
- [BREAKING] setConnectorDetails method in ConnectionStringBuilder accepts a Map instead of varargs of Pairs.
- [BREAKING] Field visibility changes in CslStringFormat from public to private.
- [BREAKING] All synchronous queued and streaming ingestion APIs now delegate to their asynchronous counterparts
  internally and block for results.
- [BREAKING] Streaming client no longer check for blob size and if it exists.
- [BREAKING] Exceptions thrown the ingest API are now RuntimeExceptions: IngestionServiceException, IngestionClientException.

### Added
- The SDK now provides Reactor Core-based asynchronous APIs for all queued and streaming ingestion endpoints,
  enabling non-blocking operations.

### Fixed
- Improved error messages and code quality

## [6.0.3] - 2025-25-06
### Fixed
- Fixed `ManagedIdentityTokenProvider`


## [6.0.2] - 2025-24-04

### Fixed
- Update azure-bom to 12.2.8, to remove internal dependencies on jackson-xml.

## [6.0.1] - 2025-10-04

### Added
- The SDK now provides Reactor Core-based asynchronous APIs for all query, management, streaming query/ingestion (StreamingClient) endpoints,
enabling non-blocking operations. You can read more about Reactor Core and [Mono type here](https://projectreactor.io/docs/core/release/api/).
- `ConnectionStringBuilder` now supports keywords without regards to spaces or case. It now supports `toString()` that prints a canonical connection string, with censored secrets by default.

### Changed
- [BREAKING] All synchronous query/management, streaming query/ingestion (StreamingClient) APIs now delegate to their asynchronous counterparts
internally and block for results.
- [BREAKING] Make ManagedStreamingQueuingPolicy internal, expose just a factor
- [BREAKING] Don't allow users to pass raw data size, provide it only if we have it

- [BREAKING] Removing max keep alive from HttpClientPropertiesBuilder.
### Fixed
- Fixed edge cases in query timeouts.
- Long Queries would time out after 2 minutes. Remove keep alive timeout to fix.


## [6.0.0-ALPHA-01] - 2024-11-27
### Added
- A new policy heuristic for choosing between queuing and streaming in Managed streaming client. A policy can be configured
based on the size, format and compression of data. This will also allow users to stream bigger than 4mb non-compressed data (which was the previous limit).
- Added support for the http protocol, only for connection without authentication.
### Fixed
- Some better error messages

### Changed
- Replaced Apache CloseableHttpClient with configurable azure-core client.
- [BREAKING] HttpClientFactory now accepts clients implementing azure-core HttpClient.
- [BREAKING] HttpClientProperties and HttpClientPropertiesBuilder now use azure-core ProxyOptions.
- Data client now wraps internal HTTP client.
- Moved HTTP request tracing logic into a builder class.
- Moved HTTP request building logic into a builder class.
- [BREAKING] Redirects are disabled by default. Use ClientRequestProperties "client_max_redirect_count" option 
    to enable. Default changed to 0.
- [BREAKING] Added exception to signature of ResourceAlgorithms.postToQueueWithRetries.
- [BREAKING] Removed maxConnectionsPerRoute as it was not easily provided by azure-core.
- [BREAKING] IPv6 addresses must now be enclosed in brackets ( [] ) within URLs.
- Removed the dependency on Apache HTTP client URIBuilder for URL parsing.

## [5.2.0] - 2024-08-27
### Fixed
- Used Msal user prompt old code which is deprecated in the new version coming from last bom update resulted in method not found exception.
### Added
- Proxy planner support for http client
- Introduce a new `supportedProtocols` field in `HttpClientProperties` to allow specifying SSL/TLS protocols.

## [5.1.1] - 2024-07-25
### Fixed
- Fix population of application and client version for tracing

## [5.1.0] - 2024-06-25
### Added
- Azure CLI authentication
- Enhanced the robustness of the ingestion client
### Fixed
- Solved dependency issues

## [5.0.5] - 2024-03-06
### Fixed
- Fixed bugs in how ClientRequestProperties' servertimeout is set/get, and aligned the 3 different ways to set/get this option
- Replaced deprecated OpenTelemetry dependency
- Fixed ConcurrentModificationException bug in ranked storage account buckets

## [5.0.4] - 2024-01-23
### Fixed
- Getting ingestion resources could fail with containers list being empty.
- Added missing headers in commands.
- Throw KustoServiceQueryError when Kusto service result includes OneApiError(s).

### Changed
- Changed binary files data format compression to `false`.
- Enforce valid server timeout range.

## [5.0.3] - 2023-11-27
### Fixed
- IOException is sometimes considered transient.

### Added
- Smarter way for retries with StorageAccounts.
- Support for new PlayFab domain.
- Retries on metadata fetch.

## [5.0.2] - 2023-08-24
### Fixed
- Close the HTTP response properly.

## [5.0.1] - 2023-07-31
### Added
- Automatic retries for queued ingestion.
- Methods `executeQuery`, `executeMgmt` to call with a specific type.

### Fixed
- Timer was used if authentication throws after client was closed.
- Public client credentials (user prompt, device auth) are synchronized - so that users are prompted once.
- Msal version was outdated after some changes and collided with azure-identity msal dependency.

## [5.0.0] - 2023-06-27
### Fixed
- Reverted back to using Java 8.
- Updated BOM version and msal.
- Replaced non-ascii characters in headers to comply with the service.

### Security
- Disabled redirects by default to enhance security.

## [4.0.4] - 2023-02-20
### Added
- Added new Trident endpoint support.

## [4.0.3] - 2023-02-14
### Changed
- Aligned HTTP header sending with the other SDKs.

## [4.0.1] - 2022-12-15
### Added
- Added Trident endpoint support.

## [3.2.1-nifi] - 2022-12-07
### Changed
- Incorporated Jackson removal from version 4.0.0 to support newer environments.

## [4.0.0] - 2022-11-27
### Changed
- [BREAKING] The minimum JDK version for the SDK is now up to JDK 11.
- [BREAKING] Updated to Blob Storage v12 SDK.
- [BREAKING] Removed org.json library. Exception signatures have been changed accordingly.
- Automatically add process name and username to queries.
- Upgraded apache.commons.text to version 1.10.0 to address security issues.
- Improvements to Quickstart documentation.

## [3.2.1] - 2022-11-27
### Changed
- Security fix: Upgraded apache.commons.text to version 1.10.0.

## [3.2.0] - 2022-10-09
### Added
- HTTP Keep-Alive header support.
- Deprecated constructors in favor of new ones.
- Support for special characters in table names.
- Javadocs and other documentation improvements.
- Added the capability to ignore the first record during ingestion.

### Fixed
- Endpoint validation improvement.
- MSAL scopes URL fixed to properly append ".default".

## [3.1.3] - 2022-07-11
### Added
- Introduced `QueuedIngestClient` interface for queued ingestion options.

## [3.1.2] - 2022-06-21
### Fixed
- System properties such as proxies not working for cloudinfo - this usage is now working: java -ea -Dhttp.proxyHost=1.2.34 -Dhttp.proxyPort=8989 -Dhttps.proxyHost=1.2.3.4 -Dhttps.proxyPort=8989
### Changed
- [BREAKING] Change default authority of device authentication to "organizations"

## [3.1.1] - 2022-05-29
### Added
- Option to set client version for tracing.
- Enhanced date/time formatter.

### Fixed
- Acceptance of valid cluster URIs clarified.
- Support for proxy system properties established.

## [3.1.0] - 2022-03-20
### Added
- Shared HTTP client across requests.
- Support for non-oneapi exceptions.
- Increased visibility for specific APIs.
- Ingestion improvements, including optional first record ignore.
- Implementation of validation policies.

### Fixed
- Fixed Quickstart Maven dependency.
- Fixed `getIntegerObject()` return type.

### Improved
- Github actions now triggered on pull requests.

[5.0.4]: https://github.com/user/repo/compare/v5.0.3...v5.0.4
[5.0.3]: https://github.com/user/repo/compare/v5.0.2...v5.0.3
[5.0.2]: https://github.com/user/repo/compare/v5.0.1...v5.0.2
[5.0.1]: https://github.com/user/repo/compare/v5.0.0...v5.0.1
[5.0.0]: https://github.com/user/repo/compare/v4.0.4...v5.0.0
[4.0.4]: https://github.com/user/repo/compare/v4.0.3...v4.0.4
[4.0.3]: https://github.com/user/repo/compare/v4.0.1...v4.0.3
[4.0.1]: https://github.com/user/repo/compare/v4.0.0...v4.0.1
[4.0.0]: https://github.com/user/repo/compare/v3.2.1-nifi...v4.0.0
[3.2.1-nifi]: https://github.com/user/repo/compare/v3.2.1...v3.2.1-nifi
[3.2.1]: https://github.com/user/repo/compare/v3.2.0...v3.2.1
[3.2.0]: https://github.com/user/repo/compare/v3.1.3...v3.2.0
[3.1.3]: https://github.com/user/repo/compare/v3.1.2...v3.1.3
[3.1.2]: https://github.com/user/repo/compare/v3.1.1...v3.1.2
[3.1.1]: https://github.com/user/repo/compare/v3.1.0...v3.1.1
[3.1.0]: https://github.com/user/repo/compare/v3.0.0...v3.1.0
