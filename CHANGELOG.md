# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Security
- **TLS by default.** `NewClient` and `NewAdminClient` always dialled plaintext (the `Secure` option was ignored), so tokens and admin secrets crossed the network unencrypted. Both now use TLS with the system roots for every address except loopback and unix sockets. New options: `WithTLS`, `WithInsecure`, `WithCACert`, `WithCACertFile`, `WithServerName`, `WithTLSConfig`; `NewAdminClient` takes them as variadic options. **Behaviour change:** plaintext to a non-loopback host now needs `WithInsecure()`.

### Fixed
- `Find` (and `Query().All`) ignored `Sort` and `Skip`. It now uses `RunQuery`, which applies sort, skip and limit on every server version. A sort map with several fields is applied in alphabetical order of field name.

## [2.0.0] - 2026-12-19

### Changed
- **Module path is now `github.com/mongorpc/mongorpc-go/v2`** (Go semantic import versioning). Update imports to `github.com/mongorpc/mongorpc-go/v2/mongorpc`; v1 stays available at the old path.
- `ChangeStreamOptions.ResumeAfter` takes the `[]byte` resume token (breaking).

### Added
- **Idempotent writes.** `InsertOne`, `InsertMany`, `UpdateByID`, `UpdateOne`, `UpdateMany`, `DeleteByID`, `DeleteOne` and `DeleteMany` accept `mongorpc.WithIdempotencyKey(key)`; a v2.0 server applies a write with a given key once and returns the first result to retries. The new variadic option keeps existing calls compiling.
- **Resumable `Watch`**: reconnects with exponential backoff after network failures and continues from the last resume token (including server heartbeats), so no change is missed. When the server can no longer resume, the channel delivers a `ChangeEvent` with `OperationType` `"resync"`. New `ChangeStreamOptions` fields `StartAfter`, `DisableReconnect`, `OnResumeToken` and `OnError`; `OnResumeToken` reports a token only after you receive the next item, so a persisted token never skips an unfinished change. `ResumeAfter` now takes the `[]byte` token and is sent to the server. Events carry `ResumeToken` and `ClusterTime`.
- `OnSnapshot` and `OnQuerySnapshot` re-read after a resync.

### Fixed
- `OnSnapshot` never reported changes: its `$match` on `{"$oid": ...}` matched nothing. It now watches the collection and keeps the document's own changes.
- `ChangeStreamOptions.ResumeAfter` was ignored.

## [1.0.0] - 2026-01-05

### Added
- **Admin SDK**: Full implementation of `AdminClient` for privileged operations.
  - `CreateIndex`, `DropCollection`, `CreateCollection`.
- **Change Streams**: Implemented `OnQuerySnapshot` for real-time query updates.
- **Bulk Operations**: Added `BulkWrite` support.
- **Real-time**: Robust `OnSnapshot` and `OnQuerySnapshot` support with `updateLookup` logic.

### Changed
- **API**: Refactored `Client` to standard `Connect` pattern.
- **Dependencies**: Updated to latest generated protos from `mongorpc`.

### Fixed
- **Sync Issues**: Fixed data coherence in real-time listeners.
