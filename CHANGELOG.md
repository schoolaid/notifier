# Changelog

## [Unreleased]

### Added
- Initial implementation: `NoteCreatedPayload`, `PushBatchPayload`, `EmailBatchPayload` with validating builders.
- `NotifierManager` with `publish` / `publishBatch` / `publishAsync` and `PublishResult` outcomes.
- Lazy-connect `RdKafkaProducer`, `NullProducer` for disabled mode.
- Audit logging via `DeliveryLogStore` (Eloquent default, publishable `notification_logs` migration).
- `Notifier::fake()` testing helpers.
- Contract tests against JSON Schemas vendored from `schoolaid-notifications` (2026-07-13 sync; `note_id` locally patched to optional — see docs/contracts).

### Changed
- Require Laravel `^12.0` (was `^11.0|^12.0`). Every Laravel 11 release is blocked by unpatched security advisories, so the branch is neither installable nor testable; `orchestra/testbench` narrows to `^10.0` accordingly.
