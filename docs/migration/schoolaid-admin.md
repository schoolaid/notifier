# Migration Guide — schoolaid-admin

How schoolaid-admin moves from its bespoke notification plumbing (`docs/code/notifications/` in that repo) onto this package. This is a **future** migration — the package must be built and battle-tested (ideally in marketaid) first. Written now so package design decisions stay migration-compatible.

## What admin keeps (not package concerns)

| Stays in admin | Why |
|---|---|
| Recipient resolvers (5) + note recipient handlers (9 handlers / 12 types) | Walk admin's Eloquent models; produce the data builders consume |
| `NotificationTemplateResolver`, localized titles/content | Content is app domain |
| Legacy path (`NoteLegacyDispatcher`, `SendNote*Job`, `SendFirebasePushJob`) | No-Kafka fallback; retire separately when Kafka is always-on |
| `Resend/` backfill services | Read the audit log; port later to read `notification_logs` (or keep via store rebinding) |
| Event/listener wiring (`NoteCreated` → `DispatchNoteNotifications`, etc.) | Orchestration, not production |

**Warning carried over from admin's docs:** 14 permission listeners (`Send*Approved/RejectedNotification`) are dead code — events never dispatched. The live triggers are direct service calls (`StatusNotificationMessage` from each permission service's approve/reject method). Migrate the **services**, don't waste time on the listeners; deleting them is a nice side quest.

## Class-by-class mapping

The 9 live message classes and what replaces their Kafka plumbing. "Sync" = admin's `SyncKafkaMessage` inline path → `Notifier::publish[Batch]()`; "Async" = `ProduceKafkaNotificationJob` path → `Notifier::publishAsync()`.

| Admin message class | Topic(s) today | Path | Package replacement |
|---|---|---|---|
| `NoteMessage` | `note_created`(+priority) + staff-CC emails to `email_batch` | Async | `NoteCreatedPayload` per student + `EmailBatchPayload` per staff CC, one shared `traceId`, `publishAsync()` |
| `StudentPermissionMessage` | `push_batch` | Sync | `PushBatchPayload` per (user, language), `publishBatch()` |
| `StatusNotificationMessage` | `push_batch` + family emails to `email_batch` | Sync | `PushBatchPayload` + `EmailBatchPayload`, `publishBatch()` |
| `CalendarMessage` | `push_batch` | Async | `PushBatchPayload`, `publishAsync()` (from the live `SendCalendarEventNotification` listener) |
| `AttendanceMessage` | `push_batch` | Async | `PushBatchPayload` |
| `AccessQrMessage` | `email_batch` | Async | `EmailBatchPayload` (QR generation/S3 upload stays in admin; builder gets the final URL) |
| `EcaAuthorizationCreatedMessage` | `push_batch` | Async | `PushBatchPayload` (listener is live) |
| `MedicalFormMessage` | `push_batch` + conditional `email_batch` | Sync | `PushBatchPayload` + conditional `EmailBatchPayload`, `publishBatch()` |
| `PasswordResetMessage` | `email_batch` | Async | `EmailBatchPayload` (notifiable is a `UserEmail`; `studentId: 0` convention) |

The interfaces these classes implement (`KafkaableMessage`, `SyncKafkaMessage`, `HasAdditionalKafkaMessages`) have **no package equivalent by design**: "additional messages" become just more payloads in the same `publishBatch()` call; sync-vs-async becomes an explicit method choice at the call site.

## Phased plan

Each phase is independently shippable; the two systems coexist because package config (`NOTIFIER_*`, `config/notifier.php`) is disjoint from admin's `config/kafka.php`.

1. **Install & shadow nothing.** Require the package, publish config, keep `NOTIFIER_ENABLED=false`. Zero behavior change.
2. **Log-store decision.** Either publish the `notification_logs` migration (new table; port `Resend/` readers later) or rebind `DeliveryLogStore` to a `NotificationPushLogStore` adapter writing to the existing `notification_push_log` (keeps `Resend/` untouched). **Recommendation: rebind first, new table later** — smallest blast radius.
3. **Migrate one sync flow end-to-end** (suggested: `StudentPermissionMessage` — simplest payload, sync, well-understood contract in `docs/kafka-contracts/permission-created.md`). Service builds `PushBatchPayload`s, calls `Notifier::publishBatch()`, keeps its try/catch. Verify wire bytes against the old path in staging (consume both, diff payloads).
4. **Migrate remaining direct-mode flows** (status, calendar, attendance, ECA, medical, QR, password reset), one PR each, using the mapping table.
5. **Migrate notes** (`NoteMessage` → `NoteCreatedPayload` construction inside `DispatchNoteNotifications`/`NoteResendService`). Largest payload; the contract tests make the shape mechanical.
6. **Decommission**: delete `KafkaChannel`, `KafkaMessageDispatcher`, `ProduceKafkaNotificationJob`, `KafkaProducer(Interface)`, `KafkaServiceProvider`, `config/kafka.php`, the `Kafkaable*` contracts, and the dead `SendKafkaMessage` job (already broken — uses an uninstalled package). `via()`/channel system shrinks to the legacy path only.

## Behavioral deltas to sign off explicitly

Differences from today's admin behavior that migration will introduce — each needs a deliberate "yes" during phase 3–5 review, not a silent change:

1. **Validation gets strict.** Today a malformed `toKafka()` array produces garbage that the Go side DLQs; post-migration `build()` throws in the producing request/job. Failures move earlier and become visible (that's the point — but the try/catch wrapping each service call must stay).
2. **Partition keys change format** on direct topics (`student_id` → `{student_id}-{user_id}`). Consumer provably doesn't rely on keys; ordering-per-student weakens to ordering-per-user — acceptable, but stated.
3. **Producer connects lazily** instead of per-request at boot — strictly better under Octane; watch first-produce latency on cold workers.
4. **`note_id` omitted vs. absent-by-accident** — direct payloads formally omit `note_id` when null (today it's just missing from hand-built arrays; same wire result, now guaranteed).
5. **Audit rows for `skipped`** — when disabled, the package still logs (status `skipped`); admin's current dispatcher logs nothing when Kafka is off (legacy path has its own logging). Harmless, but the log store adapter must handle the status.

## Config mapping

| Admin (`config/kafka.php`) | Package (`config/notifier.php`) |
|---|---|
| `enabled` / `KAFKA_ENABLED` | `enabled` / `NOTIFIER_ENABLED` |
| `brokers` / `KAFKA_BROKERS` | `brokers` / `NOTIFIER_KAFKA_BROKERS` |
| `topics.note_created`, `.note_created_priority`, `.push_batch`, `.email_batch` | `topics.*` (same logical keys) |
| `topics.sms_batch`, `.whatsapp_batch`, `.dlq`, `.retry` | **No equivalent** — reserved/unused topics don't move; add payload classes if they ever become real |
| `producer.*` (native rdkafka keys) | `producer.*` (copy admin's tuned values verbatim) |
| `rollout.*` | **No equivalent** — inert scaffolding, documented as such in admin's docs; do not port |
