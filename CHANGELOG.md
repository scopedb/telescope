# CHANGELOG

All notable changes to this project will be documented in this file.

## Unreleased

## v0.5.0 (2026-12-22)

### Breaking changes

* `NewFactoryWithRegistries` now panics if either registry is nil instead of keeping status private per exporter instance and disabling capture. `NewFactory` now creates fresh status and capture registries for the factory; custom distributions that passed nil registries should pass `NewStatusRegistry()` and `NewCaptureRegistry()` or switch to `NewFactory()`.
* Upgrade the ScopeDB Go SDK from v0.8.0 to v0.12.0. Append error classification now requires the modern `{"error":{"code","message"}}` response envelope; legacy unwrapped or malformed error responses are treated as ambiguous instead of confirmed rejections. Statement IDs in query errors are opaque strings.

### Bug fixes

* Encode pre-built NDJSON rows with the SDK's `MarshalAppendRow` so finite floating-point values above `2^54` and below `1e21`, including values inside nested objects and arrays, emit explicit float tokens such as `18022417839848888.0`. This prevents ScopeDB from rejecting the whole batch as inexact integers.

### Improvements

* Custom Go builds now require Go 1.27.5 or later. Update the OpenTelemetry Collector modules to v0.165.0 (stable modules v1.71.0) and `golang.org/x/net` to v0.64.0 to clear the vulnerabilities reported by `govulncheck` (GO-2026-7037, GO-2026-7038, GO-2026-7039, GO-2026-7044, GO-2026-7049, GO-2026-7051, GO-2026-7052, GO-2026-7058).

## v0.4.1 (2026-12-10)

### Bug fixes

* Isolate delivery status per named `scopedb` exporter component so multiple exporters for the same signal no longer share written, dropped, or invalid counters and table attribution; the registry snapshot merges components by signal.

### Improvements

* Custom Go builds now require Go 1.27.4 or later. Update the OpenTelemetry Go modules to v1.47.0 and `github.com/klauspost/compress` to v1.20.2 to clear the vulnerabilities reported by `govulncheck` (GO-2026-6975, GO-2026-6974, GO-2026-6865, GO-2026-6859).

## v0.4.0 (2026-11-03)

### Breaking changes

* Rename delivery configuration `unknown_retry` to `ambiguous_retry`, status fields and metrics from `unknown` to `ambiguous`, and the permanent-drop reason `permanent_rejected` to `permanent_failed`. Old configuration keys are rejected. See the [v0.3 migration guide](docs/migration-v0.3.md) for Go APIs, JSON fields, metrics, and rollout steps.
* Use whole-batch ScopeDB outcomes: permanent server rejection drops that batch without isolating rows from legacy diagnostics, then delivery continues with later batches. Local mapping failures still affect individual records.
* Upgrade the ScopeDB Go SDK to v0.8.0. Client timeouts after connection acquisition are no longer replayed, even with `ambiguous_retry` enabled. Malformed HTTP 429 responses are ambiguous and no longer qualify for safe automatic retry.

### Bug fixes

* Honor explicit server retry refusal during ambiguous replay. A later rejection cannot resolve an earlier ambiguous write; final accounting keeps those records separate from confirmed failures.
* Send the CLI query timeout using the server's supported `timeout_seconds` field so `telescope query --timeout` limits remote execution as well as local waiting.

### Improvements

* Reuse mapped batches across retries and advance past settled records without rebuilding OTLP requests.
* Include a Prometheus alert for terminal ambiguous outcomes, which are excluded from confirmed writes and drops and may leave the queue empty.
* Custom Go builds now require Go 1.27.3 or later.

## v0.3.0 (2026-10-26)

### Breaking changes

* Replace the v0.2 `path`, `schema_version`, and `create_tables_if_not_exist` configuration with explicit per-signal tables and mappings. Tables are user-managed; Telescope no longer creates them while ingesting. Use the [v0.2 compatibility mapping and migration procedure](docs/migration-v0.2.md) to preserve existing queries, drain the old queue, and switch to a new queue volume.
* Rename `telescope daemon` to `telescope run`. Move raw Collector commands to `telescope advanced collector` and remove the application-layer query server.
* Use the Collector batch processor for batching; `sending_queue.batch` is unsupported. Native operational HTTP listens on `127.0.0.1:8080` by default; set `--http-addr` or `TELESCOPE_HTTP_ADDR` for remote access.
* Custom Go distributions import `github.com/scopedb/telescope/scopedbexporter` and register `NewFactory`. Append clients and intermediate records are private. Builds require Go 1.27; macOS binaries require macOS 13 or later.

### New features

* Map logs, traces, and metrics into selected ScopeDB columns, with ordered fallback sources, defaults, constants, and explicit casts. Inspect samples, preview rows, plan additive table changes, and validate destinations before receiving traffic.
* Capture bounded OTLP samples with a standalone listener or from a running instance. Verify synthetic delivery, inspect local delivery status, and execute a single ScopeQL statement from the CLI.
* Preserve pending telemetry in disk-backed queues across restarts, or select an explicit memory queue. Configure receiver addresses, memory limits, batching, delivery, retries, and self-metrics in the same YAML as signal mappings. Inspect effective values and sources with `validate`, receive warnings about environment overrides, and derive memory queue defaults from the shared process budget.
* Opt into bounded replay of transient unknown append outcomes, including per-attempt timeouts, when duplicate rows are acceptable, with separate replay counters and conservative final accounting.
* Report confirmed writes, known drops, and unknown append outcomes separately. Push delivery and Collector metrics to an OTLP gateway with configurable resource attributes and gzip compression while retaining operational HTTP and Prometheus metrics with consistent delivery counters.
* Provide Docker Compose and Kubernetes StatefulSet examples, Linux amd64/arm64 images, and self-contained archives for macOS arm64 and Linux amd64/arm64.

### Improvements

* Bound shutdown waiting with `shutdown_timeout` (30 seconds by default) and configure runtime logging with `telemetry.log_level` (`warn` by default). Deadline expiry exits with an error; remaining delivery and final metrics are best-effort. See the [shutdown and queue guidance](docs/deployment.md#queue-ownership-and-sizing).
* Use synchronous ScopeDB Append acknowledgements and honor `Retry-After`. Retry connection failures known to precede dispatch and unstructured HTTP 429 rejections; keep unstructured HTTP 503 and post-dispatch failures unknown. Isolate identifiable invalid rows while delivering valid neighbors; retry only unsettled rows during a running export. Unknown outcomes are terminal by default, while crash recovery retains the documented [queue replay boundary](docs/exporter.md#append-and-retry-semantics).
* Keep the receiver available during a ScopeDB outage. Readiness reflects local Collector health; destination verification is reported separately.

For earlier releases, see [GitHub Releases](https://github.com/scopedb/telescope/releases).
