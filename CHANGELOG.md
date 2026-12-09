# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.1] - 2026-12-09

### Changed
- Published as `schoolaid/notifier`. 0.1.0 was published as `evtray/notifier`; the PHP namespace (`SchoolAid\Notifier\`), the `notifier` config key, the publish tags, the migration file name and the queued job class are unchanged. Remove `evtray/notifier` when you require this package; `composer.json` now declares a conflict with it so both can't be installed together.

### Added
- Laravel 13 support (`laravel/framework` `^11.0|^12.0|^13.0`); dev: testbench 11, Pest 4. CI matrix: Laravel 12 on PHP 8.2-8.4 and 13 on PHP 8.3-8.4. Laravel 11 is still allowed but no longer tested: Composer's advisory filter blocks every 11.x release.

## [0.1.0] - 2026-07-16

First public release. Pre-1.0: the payload contract may still change in minor versions.

### Added
- Initial implementation: `NoteCreatedPayload`, `PushBatchPayload`, `EmailBatchPayload` with validating builders.
- `NotifierManager` with `publish` / `publishBatch` / `publishAsync` and `PublishResult` outcomes.
- Lazy-connect `RdKafkaProducer`, `NullProducer` for disabled mode.
- Audit logging via `DeliveryLogStore` (Eloquent default, publishable `notification_logs` migration).
- `Notifier::fake()` testing helpers.
- Contract tests against JSON Schemas vendored from `schoolaid-notifications` (2026-07-13 sync; `note_id` locally patched to optional — see docs/contracts).
