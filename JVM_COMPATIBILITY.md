# JVM compatibility target

This project targets behavioral and wire compatibility with
`@hocuspocus/server` and `@hocuspocus/provider` `4.11.0`. It is a Kotlin/Ktor
implementation, not a TypeScript API translation.

## Contract

| Surface | JVM behavior |
| --- | --- |
| Framing | Hocuspocus opcodes, document routing, optional session IDs |
| Authentication | v4 token flow, provider version, read-only mode, token refresh |
| CRDT | Yjs update V1 sync steps, updates, replies, and status |
| Awareness | y-protocols clocks, tombstones, ownership, query, and broadcast |
| Lifecycle | Single-flight load, ordered hooks, serialized store, safe unload |
| Limits | Bounded frames, updates, queues, documents, routes, and awareness |
| Ktor | Bounded channels, request context, route and shutdown ownership |
| Multi-node | Redis sync, loop prevention, bounded queues, and store locking |

Node HTTP server APIs are intentionally replaced by Ktor. The browser provider
and wire protocol remain the interoperability boundary. Compatible CRDT states
may have different byte encodings.

## Verification

The pinned JavaScript oracle connects independent Provider/Y.Doc clients to the
Ktor server and checks authentication, session routing, sync, awareness,
stateless messages, persistence, and reconnect behavior. Nested-value coverage includes
514 container levels sent by the real Provider and 10,000-level update inspection,
persistence, reload, and adjacent text formatting through the JVM adapter. No depth
cutoff is enabled.

`upstream-server-test-matrix.json` maps the pinned `4.11.0` server and selected
Redis/S3/throttle extension scenarios to named JVM contract tests. Because
upstream switched from Lerna to Changesets at `v4.11.0` (so `gitHead` differs by
package and `@hocuspocus/extension-s3` omits `gitHead`), the verifier checks
exact npm version, per-package `gitHead` (or `null`), and `pnpm-lock.yaml`
SHA-512 integrity across all eight pinned `@hocuspocus/*` packages, plus
scenario totals, target files, minimum test counts, and JUnit discovery.
Several upstream assertions intentionally map to one lifecycle contract; the
matrix is not a one-test-per-assertion claim.

The `0.1.19-SNAPSHOT` source build targets the published YKS `0.2.23` release.
Hocuspocus and YKS use Kotlin 2.4.21 and Gradle 9.9.4. Standalone consumers
also verify the Kotlin 2.3.21 compiler baseline through the Build Tools API
without loading the old Gradle plugin. The YKS `v0.2.23` source commit is pinned
consistently in CI, soak, and publication workflows.

Hocuspocus uses only standard Yjs updates. YKS-specific lossless envelopes and
experimental Yjs 14 facades are outside this server contract.

The 4.7.1 patch contracts include:

- Authenticated Ktor sessions use Ktor's native Ping/Pong deadline when its pinger is enabled. Healthy silent clients stay connected; disabling the pinger restores the core idle timer. The core authentication deadline is never delegated. Custom transports can report control-frame activity with `ClientSession.touch()` or implement `HeartbeatSocketTransport` when they enforce their own heartbeat timeout.
- Completion or rejection of an authentication hook after its route closes cannot load a document, establish a connection, or send an authentication response.
- Awareness hooks inspect and veto inbound tombstones through `removedClients`. Removing an ID from this set leaves its clock and state unchanged; `ignoredClientIds` remains available for compatibility. No scratch awareness instance is created.
- Failed loads run the JVM-specific `onLoadDocumentFailure` cleanup hook and destroy the unpublished document before releasing waiters. The original load error is preserved. Redis releases its subscription and workers before a retry. Normal unload callbacks remain exclusive to published documents.
- JVM load hooks return bytes, so the upstream self-apply optimization for document objects does not apply.

The browser provider's page-hide flush, reconnect, `authenticate()`, forced-close, and retry-option fixes are consumed through the pinned official `4.11.0` package.

The `4.8.0` through `4.11.0` compatibility alignment includes:

- **Redis last-connection awareness removal (`#1175`):** `RedisExtension.onAwarenessUpdate` no longer skips publishing when `connections()` is already empty, so the final disconnecting client's awareness tombstone reaches peer nodes. Unload waits for pending client removal hooks outside the mutation lock before destroying the document, including when `disconnectDelay` is zero. If a hook stalls beyond `HocuspocusConfiguration.timeout`, cleanup reports the timeout through `onError` and continues.
- **Already satisfied in JVM:** `afterLoadDocument` failure cleanup and unpublished-load isolation (`#1186`, `#1206`), document instance identity during unload (`#1174`), `onDisconnect` error isolation (`#1232`), no scratch `Awareness` allocation (`#1198`, `#1215`), deleting the connection before removing awareness states (`#1200`), single-error propagation in hook chains (`#1247`), non-blocking store retries after failure (`#1251`), and idempotent server shutdown (`#1257`).
- **Intentional JVM divergences / deferred items:**
  - `shutdown()` fails loud with `HocuspocusShutdownException` and stays retryable when persistence fails instead of force-unloading unsaved changes (`#1194`).
  - `ThrottleExtension` defaults to `UnknownAddressPolicy.Reject` and `HocuspocusRequest::remoteAddress` rather than trusting forwarding headers; use `UnknownAddressPolicy.Allow` and a trusted `addressResolver` to skip empty IPs (`#1230`).
  - `RedisExtension` keeps `lockTimeout >= 10ms` (`#1196`) and always honors `disconnectDelay` because subscription runs in `afterLoadDocument` rather than `onLoadDocument` (`#1197`, `#1233`); automatic full-document resync after a Lettuce pub/sub reconnect (`#1217`) is not yet implemented.
  - A separate `authenticationTimeout` field (`#1213`) is deferred to preserve the locked `HocuspocusConfiguration` Kotlin binary ABI; Kotlin remains `2.4.21` to keep the `2.3.21` consumer compatibility baseline.

## Non-goals

- Reimplementing the browser provider or Node HTTP APIs.
- Sending private YKS data to JavaScript clients.
- Claiming source, API, or bug-for-bug equivalence with the Node server.
- Requiring byte-identical updates when state and state vectors converge.
