# Changelog

All notable changes to this crate are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the crate
adheres to [Semantic Versioning](https://semver.org/). Major and minor versions track
the Go module [`github.com/Jolly23/natslink`](https://github.com/Jolly23/natslink)
whose semantics this crate implements (`natslink::GO_REFERENCE_VERSION`).

## [Unreleased]

## [1.9.0] - 2026-12-14

### Added
- Optional runtime placement through `RuntimeOptions` and additive
  `new_with_runtime` / `new_mirrored_with_runtime` constructors. Connection
  supervision, readers and mirrored senders stay on the selected Tokio runtime
  across reconnects and pause/resume; Handler invocation and polling can run on
  a separate runtime. Existing options structs and constructors remain compatible.
- Cross-runtime Sync dispatch preserves ordered waiting, panic propagation and
  cancellation when its reader is aborted. Pool shutdown still waits for active
  callbacks; Sync and PerMessage callbacks retain their existing stop boundary.
- `SubscriberOptions::new_sync` and `handler_sync` (`SyncHandler`): zero-allocation
  synchronous subscription callbacks that execute directly without per-message
  `BoxFuture` heap boxing in `Pool` and same-runtime `Sync` modes (and work
  across isolated `RuntimeOptions::callbacks` runtimes).
- `probe_each`: non-panicking multi-endpoint startup probe paired with
  `must_probe_each`.
- `PublisherPool::queue_dropped()`: sums endpoint send-queue discards once per
  endpoint rather than multiplying by per-endpoint pool size.

### Fixed
- `probe` on a comma-separated failover URL list scales its outer safety timeout
  by the server count so a full 5 s handshake blackhole on the first server
  still fails over to the next listed server, and propagates inner `flush()`
  errors instead of only outer timeouts.
- URL scanning in `redact_error` no longer stops at `"` or `'` before reaching
  `@` (matching Go's greedy URL rule against quoted/escaped credentials), and
  `secrets_of` includes percent-encoded renderings of raw special characters.
- Data-plane subscription readers reset per-endpoint rejection backoff counters
  atomically without acquiring the control-plane `state` mutex before the first
  message, and control-plane `subscribe` calls are bounded by `STOP_GRACE`.
- `Subscriber::pause()` awaits cancelled endpoint readers in parallel (bounded
  by one `STOP_GRACE` rather than `M * STOP_GRACE`).
- A degraded mirrored `Subscriber::stats()` snapshot (`connected == false`) now
  reports the first disconnected endpoint's `status` instead of `"CONNECTED"`.
- `[natslink] starting` logs both `version` and `go_reference`, `[natslink] status`
  omits inapplicable/zero optional counters to match Go grep targets, and
  `wait_connected` timeout errors report the latest redacted connection error.

### Changed
- Document that a successful `publish` only queues the message: on tokio's
  multi-thread runtime the woken send task waits in the caller's worker LIFO
  slot until the caller yields, so callers doing synchronous work after a
  publish should `yield_now().await` first.
- Pool workers dequeue buffered MPSC messages on a lock-free producer path and
  park on per-worker notifications in a LIFO idle stack with single-in-flight
  daisy-chain wakeups, keeping hot workers warm under steady load without waking
  all threads on bursts while waking every idle worker when callbacks block.
- Same-runtime `Sync` and `PerMessage` dispatch precomputes runtime equivalence
  at startup and uses lock-free stop flags, avoiding per-message `Handle` clones,
  thread-local runtime lookups and `CancellationToken` mutex checks.
- Hot-path & memory optimizations: `PublisherPool` pass-1 health checks and
  publishes share a single `Arc<Client>` snapshot; `MirrorMessage` settles each
  endpoint in one packed atomic operation; `DedupSet` omits timestamp storage in
  capacity-only mode (`window == 0`) and uses a per-instance seeded 64-bit mixer
  with `entry()` lookups; `SubState` replaces six per-endpoint hash maps with a
  contiguous fixed slice; `Link` caches precomputed `Redactor` state, uses
  `OnceLock` for immutable hooks and wakes `wait_connected` immediately on
  connect events.

- Lockfile: `url` 2.5.9 (`RUSTSEC-2026-0592`), `serde_json` 1.0.157
  (`RUSTSEC-2026-0649/0650/0659`), `serde` / `serde_core` / `serde_derive`
  1.0.230 and `pin-project-lite` 0.2.19 (replacing yanked releases).

### Notes
- Runtime placement is a Tokio-specific scheduling option; it does not change
  the shared messaging contract or the Go v1.9.0 reference. Runtime separation
  requires workload-specific measurement and is not a general latency guarantee.

## [1.8.4] - 2026-10-23

### Fixed
- Mirrored send tasks wait for client command capacity within a bounded send
  timeout instead of discarding accepted messages on a temporary full queue.
  Public `publish` remains non-blocking and each endpoint waits independently.
- Traffic statistics count actual payload admission and subscription reads
  instead of estimating payload bytes from protocol counters. Document the
  receive-buffer and direct-client boundaries imposed by `async-nats`.
- Reuse the normalized subject and a shared client snapshot on publish calls,
  removing wrapper allocations from full-queue rejection.
- URL authentication decodes percent-encoded userinfo exactly once, preserving
  literal plus signs and the distinction between encoded and separating colons.
  Error redaction covers encoded usernames and passwords, short credentials
  and quoted escape forms consistently with the Go implementation.
- `make itest` works with POSIX shells and preserves the test process's exit
  status while retaining its log.

### Added
- Shared Go/Rust contract fixtures and CI checks for deduplication, subscriber
  dispatch and redaction, plus validation of the Go reference metadata.

### Changed
- Document independent patch versions within a shared major/minor contract,
  the boundary between public non-blocking admission and internal send waits,
  and the two separate 5 s mirrored-stop phases.
- Track Go natslink v1.8.4 (`GO_REFERENCE_VERSION`); the cross-implementation
  contract CI runs against that release's commit.

## [1.8.3] - 2026-10-22

First public release. Rust port of Go natslink v1.8.3 on `async-nats` 0.50.

### Added
- `probe` / `must_probe` / `must_probe_each`: fail-fast startup checks with
  credentials redacted from every error.
- `Subscriber`: one connection, one subject; automatic reconnect, rebuild
  after a permanent close with re-subscribe, three dispatch modes
  (`Workers::Pool`, `Workers::Sync`, `Workers::PerMessage`), optional `gate`,
  optional byte-level `dedup` (`DedupSet`, shareable across subscribers),
  runtime `pause` / `resume` with partial-failure self-healing, probe-free
  recovery of a server-rejected SUB on a rebuild schedule.
- `Publisher` / `PublisherPool`: non-blocking `publish` (`Error::BufferFull`
  when the outbound queue is full), round-robin with health-first failover.
- Mirroring: `Subscriber::new_mirrored`, `Publisher::new_mirrored` (at most 5
  endpoints), `PublisherPool::new_mirrored` (at most 64). A mirrored pool
  runs one bounded send task per endpoint (4096 messages / 16 MiB); a single
  URL degrades every mirrored constructor to its plain counterpart.
- `Stats` with the same field names as the Go module, `endpoint_stats()` on
  mirrored subscribers, `[natslink]` status line via `tracing`.
- Re-export of `async_nats`, `Message` and `Bytes` so hosts depend on one
  client version only.

### Changed
- Lockfile: rustls 0.23.46, rustls-webpki 0.103.16, webpki-roots 1.0.10
  (RUSTSEC-2026-0346/0347/0348/0349/0381/0382), tokio 1.54.1, tokio-util
  0.7.20, yoke-derive 0.8.4 (the 0.8.3 release was yanked).
- `fetch_update` call sites carry `#[allow(deprecated)]`: Rust 1.99 renamed it
  to `try_update`, which does not exist on the minimum supported 1.91 yet.

### Earlier behavior
See the Go module's CHANGELOG for the behavior introduced before v1.8.3.
