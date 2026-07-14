# Changelog

## [Unreleased]

### Added
- Initial implementation: `NoteCreatedPayload`, `PushBatchPayload`, `EmailBatchPayload` with validating builders.
- `NotifierManager` with `publish` / `publishBatch` / `publishAsync` and `PublishResult` outcomes.
- Lazy-connect `RdKafkaProducer`, `NullProducer` for disabled mode.
- Audit logging via `DeliveryLogStore` (Eloquent default, publishable `notification_logs` migration).
- `Notifier::fake()` testing helpers.
- Contract tests against JSON Schemas vendored from `schoolaid-notifications` (2026-07-13 sync; `note_id` locally patched to optional — see docs/contracts).
