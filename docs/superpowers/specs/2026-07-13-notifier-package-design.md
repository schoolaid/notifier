# Design: schoolaid/notifier — Laravel producer SDK for the notification pipeline

**Date:** 2026-07-13
**Status:** Approved (Edwin, 2026-07-13)
**Deliverable of this phase:** the `docs/` spec set in this repo — implementation happens later, by agents working from those docs.

## Problem

The producer-side Kafka contract for the SchoolAid notification pipeline lives implicitly inside schoolaid-admin's message classes (`toKafka()` arrays). It has drifted from its docs before, can't be shared with marketaid, and the Go service's contract docs (`schoolaid-notifications/docs/contracts/`) explicitly anticipate "a Laravel package planned to own the producer-side contract". This package is that package.

## Decisions (all confirmed with Edwin)

| # | Decision | Choice | Alternatives rejected |
|---|---|---|---|
| 1 | Scope | **Full framework**: validated DTOs + rdkafka producer + sync/async dispatch + audit log | DTOs-only; DTOs+producer without dispatch/log |
| 2 | Name | **`schoolaid/notifier`**, namespace `SchoolAid\Notifier`, own GitHub repo like nadota | `schoolaid/notifications` (collides with Go repo name), `schoolaid/notification-contracts` |
| 3 | Contract coverage | **Both modes**: `note.created` (fan-out) **and** direct `push.batch`/`email.batch` | note.created only; direct only |
| 4 | Location | New sibling folder `notifier/` | docs inside schoolaid-notifications |
| 5 | API shape | **Clean SDK**: explicit immutable DTOs + builders + `Notifier` facade. No compat layer for admin's `KafkaableMessage` family | Port admin's framework as-is (perpetuates implicit contract); hybrid with compat interfaces (permanent API surface) |
| 6 | Docs language | English | Spanish |
| 7 | Marketaid assumption | Modern Laravel (11/12), same Kafka cluster, same Go consumer | — |

## Architecture (summary — normative detail lives in docs/)

- **Payload DTOs** (`NoteCreatedPayload`, `PushBatchPayload`, `EmailBatchPayload`): readonly, builder-constructed, all validation in `build()` throwing `InvalidPayloadException` with accumulated errors. Auto-fill `event_id`/`trace_id`/timestamps. Each knows `topicKey()`, `key()`, `headers()`, `toArray()`.
- **`NotifierManager`**: `publish()` (inline ≙ admin's `SyncKafkaMessage` path), `publishBatch()` (inline, single flush), `publishAsync()` (≙ `ProduceKafkaNotificationJob`, queue `notifications`, 3 tries). Topic resolution from `config('notifier.topics.*')`.
- **`KafkaProducer` contract** with `RdKafkaProducer` (lazy connect — fixes admin's connect-at-boot problem) and `NullProducer` (disabled mode → results `skipped`).
- **`DeliveryLogStore` contract** with Eloquent default (`notification_logs` table, chunked inserts, never throws). Rebindable so admin can keep `notification_push_log` during migration.
- **`PublishResult`/`MessageResult`**: infra failures never throw; per-message outcomes (`published|failed|skipped`), one bad message never aborts a batch. Contract violations DO throw, at build time.
- **`Notifier::fake()`** with `assertPublished*` family; builders still validate under fake.
- **Contract tests**: payloads built via public API validated against JSON Schemas vendored from the Go repo (`opis/json-schema`, dev-only). Go repo is canonical; vendored copies re-synced deliberately.

## Contract clarifications this package formalizes

1. **Direct mode exists.** Go docs call `push.batch`/`email.batch` "internal — Laravel never touches this topic", but admin has produced to them for years. Package makes direct production a first-class documented contract. Follow-up: fix the Go repo docs.
2. **`note_id` requiredness.** Go schemas say required on batch topics; admin omits it for non-note sends (Go zero-values it). Package: optional, omitted when null; vendored schemas locally patched until the Go schema is fixed.
3. **Topic selection for priority notes** is a producer decision (`important` → `.priority` topic by default, overridable) — closes the "assumption to confirm" in the Go doc.
4. **Partition keys on direct topics** standardize to the fan-out format `{student_id}-{user_id}[-email]`.
5. **`version` enforcement**: `note.created`'s `version: "1.0"` is pinned by the payload class — first producer to actually enforce the declared versioning policy.

## Out of scope (permanently or for now)

Recipient resolution, templates/localization, legacy delivery fallback, retry/backfill business logic, `sms_batch`/`whatsapp_batch` (no real producer today), consumer support, runtime schema validation (build-time hand-written validation + test-time schema validation instead).

## Doc set produced in this phase

`README.md` (root) · `docs/README.md` (map) · `docs/architecture.md` · `docs/contracts/{README,note-created,push-batch,email-batch}.md` · `docs/api/{payloads,notifier}.md` · `docs/configuration.md` · `docs/kafka.md` · `docs/logging.md` · `docs/testing.md` · `docs/migration/schoolaid-admin.md`

## Implementation ordering hint (for the planning phase)

1. Payload DTOs + builders + validation (pure PHP, contract tests green against vendored schemas)
2. Config + service provider + NullProducer + manager + results (testbench)
3. EloquentLogStore + migration
4. RdKafkaProducer (guarded tests)
5. PublishNotificationJob (queue tests)
6. NotifierFake + assertions
7. Packaging polish: Pint, CI, README verification, tag `0.1.0`

## Open points carried into implementation

- Go repo doc/schema reconciliation (direct mode acknowledgment; `note_id` optionality; `student_id = 0` convention) — tracked in `docs/contracts/*.md`.
- ~~Copy admin's rdkafka tuning~~ — done: `docs/configuration.md` carries admin's production `producer.*` values verbatim (checked 2026-07-13).
