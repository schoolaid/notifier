# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-07-16

First public release. Pre-1.0: the payload contract may still change in minor versions.

### Added
- Initial implementation: `NoteCreatedPayload`, `PushBatchPayload`, `EmailBatchPayload` with validating builders.
- `NotifierManager` with `publish` / `publishBatch` / `publishAsync` and `PublishResult` outcomes.
- Lazy-connect `RdKafkaProducer`, `NullProducer` for disabled mode.
- Audit logging via `DeliveryLogStore` (Eloquent default, publishable `notification_logs` migration).
- `Notifier::fake()` testing helpers.
- Contract tests against JSON Schemas vendored from `schoolaid-notifications` (2026-07-13 sync; `note_id` locally patched to optional — see docs/contracts).
