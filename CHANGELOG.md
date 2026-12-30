## [Unreleased]

### Added
- Servers built with `-tags dev` read `typesDir` from `tether.json` and generate `tether.ts` with `query` and `mutation` references for all public queries and mutations. Inputs default to `Record<string, unknown>` and outputs to `unknown` when their respective schemas are absent. Dots in registered names create nested properties. Unchanged exports leave the file untouched.
- `Engine.RegisterAuth` selects a verifier by token prefix for WebSocket clients and HTTP actions. `AuthCtx.GetNamespacedIdentity` reads the ID for an exact namespace. Existing `SetAuth` and `GetIdentity` calls use the default namespace.
- `schema` package validates untrusted values such as query and mutation params. Schemas are built by chaining methods on `schema.String`, `schema.Number`, `schema.Int`, `schema.Bool`, `schema.Literal`, `schema.Enum`, `schema.Any`, `schema.Array`, `schema.Object`, `schema.Record`, and `schema.Union`. `Validate` returns a normalized value—unknown object keys are stripped by default, defaults are filled in, and string transforms such as `Trim` apply—and on failure an `*schema.Error` listing every problem with paths, not only the first
- `schema.Parse` validates a value and decodes the result into a Go type, including structs with `json` tags. `schema.JSONSchema` exports a schema as a JSON Schema (draft 2020-12) document for clients, documentation, and code generators; `Refine` checks are omitted from the export
- Object schemas support `Strict`, `Passthrough`, `Strip`, `Extend`, `Pick`, `Omit`, `Partial`, and `Required`. String schemas support format checks (`Email`, `URL`, `UUID`, `Datetime`), bounds, and `Regex`. Every schema supports `Optional`, `Nullable`, `Default`, `Describe`, and `Refine`
- `Engine.HTTPAction` accepts optional `ActionOption` values.
- `WithInputSchema` and `WithOutputSchema` options for `RegisterQuery`, `RegisterMutation`, and `Engine.HTTPAction`. Input schemas validate and normalize incoming params (and JSON request bodies for HTTP actions, while preserving `r.Body` for handlers) before the handler runs; output schemas are stored for introspection and client-side type generation
- `Engine.IntrospectSchema` returns a JSON Schema (draft 2020-12) document describing public queries, mutations, and HTTP actions that have configured input or output schemas
- `StorageCtx.GetFile` returns a stored file's contents and MIME type to server code, the reverse of `PutFile`. Available in queries, mutations, and HTTP actions. Only active files are found
- `storage.FileReader` is an optional adapter interface with `OpenFile`, required by `GetFile`. The built-in `local` and `s3` adapters implement it; custom adapters that do not return an error from `GetFile`
- Engine getters: `Engine.GetDB`, `Engine.GetQueries`, `Engine.GetMutations`, `Engine.GetGuards`, and `Engine.GetCheckOrigin`

### Fixed
- A minor bug where `cleanStorage` and `StorageHandler` would log SQL lookup errors when there were no download tokens or post-upload hooks to delete/run. This case is now handled gracefully.
- A bug where `cleanStorage` would throw an SQLITE_MAX_EXPR_DEPTH error when cleaning up a large number of files.

## [1.4.0] - 2026-10-09

### Added
- `Engine.HTTPAction` wraps an HTTP handler with the request's identity, guards, storage, the scheduler, and one-shot queries and mutations. `ExecuteQuery` and `ExecuteMutation` from that handler still have no caller
- `StorageCtx.RunAfterUpload` runs a mutation after a client finishes an upload started with `GetUploadURL`. The mutation receives `storage.fileID`, `storage.fileSize`, `storage.mimeType`, `storage.public`, `storage.expiresAt`, and `storage.createdAt`, plus any `X-Tether-Meta-*` upload headers as `metadata.*`. One file has one hook. The upload response does not wait for the mutation
- `auth/clerk` verifies Clerk session tokens, and `auth/oidc` verifies OpenID Connect ID tokens. Both implement `Auth` for `Engine.SetAuth`

## [1.3.1] - 2026-10-05

### Fixed
- StorageHandler now returns the correct headers on cached requests from the browser, so downloads with cached URLs function correctly

## [1.3.0] - 2026-10-05

### Added
- `StorageCtx.GetDownloadURL` takes `...storage.UploadOption`. `storage.WithDownloadExpiresIn` sets how long the download URL stays valid (15 minutes by default). `storage.UseCachedURLs` reuses an existing URL for the same file when more than five minutes remain. Either option may be passed to `SetStorage` as a default
- A subscribed query that calls `GetDownloadURL` is re-run when that URL expires, so clients receive a fresh link

### Changed
- The S3 adapter signs a download redirect until one minute after the download token expires

## [1.2.1] - 2026-10-04

### Fixed
- Initial subscriptions on the same connection no longer block each other

## [1.2.0] - 2026-10-02

### Added
- `StorageCtx.PutFile` stores a file from server code and returns its ID. The record is active immediately. `storage.WithMaxBytes` and `storage.WithExpiresIn` are ignored; `storage.Public` is honored. Not available in queries
- `storage.Public` marks an upload public. Public files are served at `GET {basePath}/public/{fileID}` with no download token. Private, missing, and not-yet-active files are not found. Passing `storage.Public` to `SetStorage` makes every later upload public
- `MutationCtx.ExecuteMutation` and `MutationCtx.ExecuteQuery` run another mutation or a one-shot query from inside a mutation, including functions registered with `Internal()`. The nested run has no caller, even when the outer mutation does. Nested query results are not subscribed or pushed to clients

### Security
- File responses set `X-Content-Type-Options: nosniff`. Types that are not safe to display in the browser, including SVG, are still sent as attachments

## [1.1.0] - 2026-09-30

### Added
- `Engine.ExecuteQuery` to run a registered query once from server code, including queries registered with `Internal()`. The run is not subscribed and does not push to clients; `ctx.DB` is read-only. There is no caller: `GetIdentity` returns `ErrNoCaller` and `ExecuteGuard` returns an error
- `Engine.ExecuteMutation` to run a registered mutation from server code, including `Internal()` mutations. Writes through `ctx.DB` invalidate subscribed queries the same way as a client mutation. There is no caller, with the same auth behavior as `ExecuteQuery`

### Changed
- Documentation for no-caller contexts (`ErrNoCaller`, `ExecuteGuard`, `Internal`) now covers `ExecuteQuery` and `ExecuteMutation` alongside scheduled tasks and crons

### Fixed
- Internally executed mutations (including scheduler and cron runs) now properly attach execution ID and action name to the database context for profiler attribution

## [1.0.0] - 2026-09-28

First stable release. Focuses on correct auth/reactivity under batching and transactions, a smaller public API, and hardening around storage, scheduling, and WebSockets.

### Breaking changes
- `RegisterQuery` no longer accepts a `dependencies` slice; dependencies come only from `TrackCollection` / `TrackTable` inside the query
- `QueryOptions` and `MutationOptions` are replaced by functional options. Pass `Internal()` to `RegisterQuery` or `RegisterMutation` to hide that function from clients
- `storage.UploadOptions` is replaced by functional options. `GetUploadURL` takes `...storage.UploadOption` (`WithMaxBytes`, `WithExpiresIn`). Pass the same options to `SetStorage` as the defaults for every upload. `SetStorage` also takes a base path, so the `/storage` upload and download routes can be mounted somewhere else
- `CreateTable` no longer accepts a table name argument
- `QueryCtx.Scheduler` and `GuardCtx.Profiler` removed (schedule from mutations; profiling is on `MutationCtx`)
- Several engine hooks are no longer exported: `ExecuteQuery`, `ExecuteMutation`, `ExecuteMutationInternal`, `InvalidateTag`, `InvalidateTags`, `OnReceiveMessage`, `OnConnect`, `OnDisconnect`, and `GetDependentQueries`
- `reactivity.Handle` no longer uses an `EngineHandler` interface; it takes a message callback directly
- Query, mutation, and guard handlers return `(any, error)` instead of a single value
- `Auth.VerifyToken` takes a `context.Context`
- `StorageAdapter.Delete` takes a `context.Context`, and `DefaultUploadOptions` is removed. Pass upload defaults to `SetStorage`
- `RegisterMutation`, `RegisterQuery`, and `RegisterGuard` panic when the name is already registered
- `Engine.EphemeralID` is now the method `Engine.EphemeralID()`
- The profiler moves from package `utilities` into package `tether`. `Engine.Profiler` is now the method `Engine.Profiler()`. `utilities.NewProfiler` is no longer available; use the engine's profiler
- Every JSON frame sent to a client includes `protocol_version`
- `QueryCtx.Dependencies` and `GuardCtx.Dependencies` are no longer exported. Record dependencies with `TrackCollection` and `TrackTable`
- `Mutation`, `Query`, and `Guard` are no longer exported
- `local.NewLocalStorage` and `local.LocalStorage` are now `local.New` and `local.Storage`. `s3.NewS3Storage` and `s3.S3Storage` are now `s3.New` and `s3.Storage`
- Minimum Go version is 1.26

### Added
- `Engine.Close()` for graceful shutdown: cancels background loops, stops the profiler and pending timers, waits for in-flight work, and releases scheduled-task claims held by this instance
- `RegisterGuard` accepts `...GuardOption`. No guard options are defined yet; the parameter is reserved so they can be added without changing the signature
- `storage.Name()` method to the storage interface, for adapters to identify themselves in the storage DB for easier migrations in the future
- `ErrEngineClosed` when scheduling work after close, and when calling `SetStorage` after close
- `ErrNoCaller`, returned by `GetIdentity` in a mutation run by the scheduler or a cron. That call used to panic
- Transaction-aware invalidation: tags from writes inside a DB transaction are published only after commit; rollbacks discard them (including Postgres `NOTIFY`, delivered only on commit)
- Read-only database access in queries and guards enforced at the connection pool (PostgreSQL read-only transactions plus SQL statement checks)
- Performance profiling for mutations via `MutationCtx.Profiler`
- Structured WebSocket `error` responses for failed subscribe, query, and mutation handling
- Query execution timestamps and client `AuthEpoch` so stale or wrong-identity results can be dropped safely
- WebSocket limits: 8KB max incoming frame size and 100 subscriptions per client
- Clients that stop reading (full send buffer or write timeout) are disconnected so they reconnect cleanly

### Changed
- Queries and mutations that return an `error` now send a WebSocket `error` frame with the error message instead of an empty `{}` as `data`; internal mutations (scheduled tasks, crons) return it as their error
- Horizontal sync: Postgres listener payloads encoded as JSON, with chunking under the 8000-byte `NOTIFY` limit
- Identity changes (login, logout, token expiry) reset guard subscriptions and auth-scoped tags, then re-run affected queries
- Nested guard execution from within a guard is rejected
- Scheduled-task and cron execution respect engine lifecycle and close
- Removed internal `queryHash` machinery
- Dependency tags on invalidation batches are ordered deterministically
- Sensitive fields (e.g. auth tokens) are redacted in debug logging; raw WebSocket payloads are no longer logged verbatim

### Fixed
- `RegisterCron` validates cron expressions at registration time
- Expired or replaced authentication could leave cached guard decisions in place, so protected subscriptions kept receiving data ([#28](https://github.com/recodeorg/tether/issues/28))
- Auth state bleeding when batching queries that call `GetIdentity()` conditionally
- Guards now fail closed on errors; several guard fingerprinting and return-type bugs
- Invalidation bypasses, wrong ordering, and missed updates (including pre-write snapshots for updates/deletes and delete-by-primary-key tagging)
- Query invalidation while a transaction is open; writes attempted from query/guard paths
- Scheduler deadlocks; invalid cron schedules; task cancellation across horizontally scaled nodes; tasks and timers not stopping on `Close`; timer task deletion and error handling gaps
- Concurrent uploads, storage cleanup loop, and download-token / failed-upload cleanup
- Local storage path traversal; unsafe browser inlining of SVG and other MIME types
- S3 adapter failing on custom `http` endpoints
- Memory leak found during audit
- Panic recovery on several background goroutines
- `SetStorage` returns a table-creation error without shutting down the engine

### Security
- Auth tokens must not appear in logs or profiler metrics (regression test added)
- Storage and download paths hardened against traversal and content-sniffing bypasses
- S3 endpoint configuration restricted to avoid unintended credential exfiltration patterns

## [0.7.0] - 2026-09-26
### Added
- Simple file upload API, provided through adapters
- Official local file storage adapter
- Official S3/S3-compatible adapter

## [0.6.0] - 2026-09-25
### Added
- Postgres support
- An optional -postgres flag for running tests with a provided postgres instance
- Horizontal scaling using listen/notify as a pub/sub

### Changed
- Removed the dbType parameter from NewEngine, it now pulls the dbType directly from GORM's Dialector

## [0.5.0] - 2026-09-25
### Added
- ctx.Scheduler.RunAfter() for scheduling mutation calls in the future
- ctx.Scheduler.Cancel() for canceling said scheduled calls
- engine.RegisterCron() for registering recurring cron jobs

## [0.4.0] - 2026-09-20
### Added
- Guard functions for improved auth performance and safety

## [0.3.0] - 2026-09-09
### Added
- Native in-engine automatic performance profiling for all queries, mutations, authentication, etc.
- Automatic batching of like-queries into a single query execution
### Changed
- Queries now execute concurrently within goroutines

## [0.2.0] - 2026-09-02
### Added
- Unit tests for all applicable functionality
### Changed
- Updated AutoTrack to check for a primary key, not a hardcoded ID value
- Removed IsAuthenticated from the Auth props
### Fixed
- SubscribeToQuery/Untrack panics when the client is not tracked
- Race condition when multiple goroutines track/subscribe/untrack a shared client
- Updating records don't invalidate old tags
- Update does not properly produce tags, causing a missed re-run
- Mutations don't invalidate queries with TrackTable
- ExecuteQuery and ExecuteMutation panic when given an unknown query/mutation
- Malformed requests cause panics
- User IDs containing quotes create malformed JSON in auth
- Auth expiry after a client disconnect causes a panic
- Executing query on untracked client causes a panic
- Three race conditions caught by testing

## [0.1.2] - 2026-08-30
### Fixed
- Package can now be pulled by `go get`

## [0.1.0] - 2026-08-30

Initial release.
