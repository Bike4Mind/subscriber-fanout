# Changelog

All notable changes to this image will be documented here.

The format is loosely based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this image follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

When you release a new version, append a section here and bump `version` in `package.json` before tagging. Consumers read this file to decide whether the new version is safe to roll.

## [Unreleased]

## [1.4.0] - 2026-12-01

### Changed
- **Mongoose 8 (`^8.24.11`)**, which brings the MongoDB Node driver 6.20. The service now supports MongoDB 8.0 servers, and still runs on 7.0.
- **An expired resume token is also recognised by error code 286** (`ChangeStreamHistoryLost`), not only by message text, on both shared and dedicated streams.

### Fixed
- **A dedicated stream whose resume token expired now restarts from the current time.** It used to restart from the subscription's `updatedAt`, which can be older than the oplog too, so it got the same error back and retried every second without going live.
- **A dedicated stream whose resume token expired now restarts even if clearing the stored token fails.** It used to stay closed until the service restarted.

### Added
- **Tests against MongoDB 7.0 and 8.0**: CI runs the suite on both. New tests cover resume across a primary step-down, the `startAtOperationTime` start, a resume token the server can no longer find, and `insertMany` events delivered once each, in order, live and on replay.

### Notes for consumers
- **Wire protocol**: unchanged.

## [1.3.0] - 2026-11-27

Change streams are now opened per collection instead of per query subscription, cutting the server-side oplog scanning that dominated slow-op time under heavy writes.

### Changed
- **One change stream per collection.** Every subscription on a collection shares a single stream; it opens with the first subscription and closes with the last. Startup and close are logged at `info` with the collection name and subscription count.
- **Filters and projections run in process.** Each subscription's `query` and `fields` are evaluated against the change event with `mingo` instead of a per-stream `$match` / `$project` pipeline. Only an allowlist of operators (`$eq`, `$ne`, `$gt`/`$gte`/`$lt`/`$lte` on numbers and Dates, `$in`, `$nin`, `$exists`, `$size`, `$all`, `$elemMatch`, `$not`, `$mod`, `$and`/`$or`/`$nor`) is evaluated in process. Any other operator, and any operand where `mingo` and Mongo disagree (`null` under a dotted path, embedded-document equality, an array inside `$in`/`$nin`, `Long`/`Decimal128`/`Binary` values), falls back to a dedicated stream built the old way, logged at `warn`. So does a query `mingo` cannot compile.
- **Query paths inside `$elemMatch` and embedded documents are no longer prefixed**, and `ObjectId` / `Date` operands are kept intact. Before, an `ObjectId` operand on any field other than `_id` was serialised as an empty document, so a filter such as `{ userId: ObjectId }` or `{ sessionId: { $in: [ObjectId] } }` never matched a live change. Those subscriptions now deliver.
- **`lastChange` is no longer written** on `querySubscriptions` per event (dedicated streams still write it, since they resume from it), and `subscribers` is only written back when the list actually shrinks. The field stays in the schema.

### Added
- Per-recipient organization MFA policy checks for bound resource updates, including inherited resource bindings. Personal resource delivery is unchanged.
- **`subscriberFanoutCursors` collection** holding one resume token per collection, flushed at most every 5 seconds and on shutdown. Restarts resume from it; an expired token is cleared and the stream reopens live. A dropped or renamed collection reopens its stream after the invalidate event. `SIGTERM`/`SIGINT` now stop the service cleanly so the flush on shutdown runs.
- **Join-while-live replay**: a subscription added to an already-open stream receives the last 30 seconds (up to 500 events) of matching changes from its `updatedAt` on.
- **Dependency `mingo` (`^7.2.7`)**, MIT, no transitive deps.
- **Tests**: `pnpm test` runs unit and `mongodb-memory-server` integration tests; CI runs them after Typecheck.

### Security
- Bump mongoose to 7.8.13 and ip-address to 10.7.6; remove unused zod.

### Notes for consumers
- **Wire protocol**: unchanged.
- **Database**: the service now reads and writes `subscriberFanoutCursors`; the task's Mongo user needs write access to it.

## [1.2.2] - 2026-10-27

Maintenance release: build cleanup and a dependency patch. No runtime behavior change.

### Removed
- **Dropped the dead `NPM_TOKEN` build-arg** from the `Dockerfile` (both stages) and the `README.md` / `CONTRIBUTING.md` build docs. All deps are public so it was always empty; the unused `ARG NPM_TOKEN` also tripped the BuildKit `SecretsUsedInArgOrEnv` lint. No change to the built image.

### Changed
- **Bumped `mongoose` (`7.8.9` -> `7.8.10`)** via Dependabot. Patch bump, already on main since July.

### Notes for consumers
- **Wire protocol**: unchanged from `1.2.1`.
- **Image**: same runtime contents as `1.2.1`; the only build difference is that the image config no longer carries an `ARG NPM_TOKEN` entry. Roll forward by bumping your image reference to `v1.2.2`.

## [1.2.1] - 2026-07-07

Security-only release: drains all open Dependabot alerts ahead of the public repo/package flip. No runtime behavior change.

### Security
- **Bumped `@aws-sdk/client-apigatewaymanagementapi` (`3.654.0` -> `^3.1080.0`) and `@aws-sdk/credential-providers` (`^3.665.0` -> `^3.1080.0`).** The stale, exact-pinned client dragged in vulnerable transitives; the modern SDK drops them entirely. This clears 8 of 9 alerts:
  - `fast-xml-parser` (`4.4.1`) - 1 critical, 2 high, 2 moderate, 1 low. No longer in the tree.
  - `uuid` (`9.0.1`) - 1 moderate. No longer in the tree.
  - `@smithy/config-resolver` (`3.0.13`) - 1 low. No longer in the tree.
- **Refreshed `esbuild` (`0.28.0` -> `0.28.1`)** via a lockfile update within `tsx`'s existing range (dev-only, 1 low). Clears the 9th alert.
- `pnpm audit` now reports no known vulnerabilities. None of these packages are used directly.

## [1.2.0] - 2026-07-06

First public open-source release, published to GHCR.

### Added
- **Apache-2.0 license** (`LICENSE.md` + `NOTICE`) and `CONTRIBUTING.md` - the
  repo is now open source.
- **Self-host support**: `WEBSOCKET_MANAGEMENT_ENDPOINT` env var to resolve the
  push target without SST (falls back to `Resource.websocket.managementEndpoint`
  under AWS), and `WEBSOCKET_DISABLE_CHUNKING=true` to send frames whole to a
  direct (non-API-Gateway) WebSocket gateway.
- **Public GHCR image**: released multi-arch (`linux/amd64` + `linux/arm64`) to
  `ghcr.io/bike4mind/subscriber-fanout`; the release workflow now targets GHCR.

### Changed
- **Dropped the `@bike4mind/common` dependency.** The three wire types it
  provided are now vendored in `src/wireTypes.ts`, so the repo builds standalone
  from a bare clone with no private-registry access. These imports were
  type-only and already elided from the build, so there is **no runtime change**.
- **`NPM_TOKEN` is now optional** in the Dockerfile (all deps are public).

### Notes for consumers
- **Wire protocol**: unchanged. The `data_update` / `pong` frame shapes and the
  `querySubscriptions` collection schema are structurally identical to `1.1.0`.
- **AWS/SST consumers**: point `SUBSCRIBER_FANOUT_IMAGE` at the GHCR image (ECS
  can pull the public image); no code change to your infra is required.
- **Self-host consumers**: run the image behind a WebSocket gateway that serves
  the `@connections/{id}` management shape, with the env vars documented in the
  README.

## [1.1.0] - 2026-06-03

### Added
- `README.md`: "Wire protocol contract" section explaining the post-extraction `@bike4mind/common` decoupling. Spells out which kinds of consumer-side changes need a fanout release first vs. ship immediately, and why the fanout's pinned `@bike4mind/common` version is now the source of truth for what the fanout *sends*.
- `README.md`: "WebSocket payload chunking" section documenting the `MAX_WS_PAYLOAD_BYTES = 120 * 1024` chunking path. Calls out that consumers picked this up for the first time at `v1.0.0` (their in-monorepo fanout had no chunking), and points future debuggers at this path for large-payload regressions.
- `README.md`: Release-workflow step now explicitly explains why we tag only `:vX.Y.Z` (no rolling `:main`), because the ECR is `IMMUTABLE`.

### Notes for consumers
- **Wire protocol**: unchanged (still `IDataSubscriptionUpdateAction` from `@bike4mind/common@2.96.0`).
- **Image bytes**: unchanged from `v1.0.0` modulo build timestamp. This is a docs-only release; consumers may bump from `:v1.0.0` to `:v1.1.0` at their convenience but there is no behavioral incentive to.
- **Why minor-bump and not patch**: `v1.0.x` was reserved for the initial extraction and the workflow-demo release. The documentation gap addressed here (especially the chunking call-out and the coupling-change explanation) is significant enough that I want `:v1.1.0` to be the first version consumers point at when someone asks "what does this thing actually do and how does it interact with `@bike4mind/common`."

## [1.0.1] - 2026-05-31

### Added
- `CHANGELOG.md` to track per-version changes (`docs only`; image bytes are unchanged from v1.0.0 modulo build timestamp).
- Expanded "Releasing a new version" section in `README.md` with the canonical workflow.

### Notes for consumers
- **Wire protocol**: unchanged (still `IDataSubscriptionUpdateAction` from `@bike4mind/common@2.96.0`).
- **Action required**: none. Consumers may bump from `:v1.0.0` to `:v1.0.1` whenever convenient. The actual runtime behavior is identical.
- This release exists to exercise the version-bump pipeline end-to-end so the workflow is proven before any real behavioral change ships.

## [1.0.0] - 2026-05-30

### Added
- Initial extraction from a consumer monorepo's in-tree fanout package (chunking-enabled version).
- Standalone Node 24 / pnpm 10.34.1 setup with pinned toolchain.
- `release.yml` workflow: tag-triggered, pushes `linux/amd64` image to the shared ECR (`123456789012.dkr.ecr.us-east-2.amazonaws.com/subscriber-fanout`) via OIDC (role `subscriber-fanout-publisher`).
- `ci.yml` workflow: typecheck + Docker smoke build on PR and push to main.
- `dependabot.yml` configured for security-only npm/docker/github-actions updates.
- Cross-account ECR read policy granted to the consumer dev/prod/preview accounts.

### Notes for consumers
- **Consumers**: cut over to consuming this image (replacing their local in-tree `subscriber-fanout` builds). Some pick up WebSocket payload chunking (`MAX_WS_PAYLOAD_BYTES = 120 * 1024`) for the first time; their previous fanout had no chunking. Strictly more capable for large payloads.

### Wire protocol
- `@bike4mind/common@2.96.0` types: `IDataSubscriptionUpdateAction`, `IMessageDataToClient`, `IMongoDocument`, `IQuerySubscriptionDocument`.
