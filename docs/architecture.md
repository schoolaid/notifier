# Architecture

`schoolaid/notifier` is a **producer SDK**: apps build immutable payload DTOs, the package validates them, produces them to Kafka, and records an audit row per message. It deliberately owns nothing about *who* gets notified or *what* the content says — that stays in each app.

## Design principles

1. **The contract is explicit.** Payload shape lives in typed DTOs validated at `build()` time, not in free-form `toKafka()` arrays. This is the direct fix for the drift problem documented in `schoolaid-admin/docs/code/notifications/` (payload shapes buried in message classes made docs and consumers guess).
2. **Fail fast on contract violations, degrade gracefully on infrastructure.** A malformed payload throws in development; a down broker never breaks an HTTP request.
3. **Every produced message leaves an audit row.** Success or failure, one row via `DeliveryLogStore` — same philosophy as admin's `notification_push_log`, behind a contract so apps can redirect it.
4. **Keep it small.** No channels framework, no recipient resolvers, no template engine. New topics = new payload class, nothing else.

## Package structure

```
schoolaid/notifier
├── composer.json               # schoolaid/notifier, PSR-4 SchoolAid\Notifier\
├── config/notifier.php         # see configuration.md
├── database/migrations/        # create_notification_logs_table (publishable)
├── resources/schemas/          # vendored JSON Schemas (see contracts/README.md)
└── src/
    ├── NotifierServiceProvider.php
    ├── NotifierManager.php             # publish() / publishAsync() / publishBatch()
    ├── Facades/Notifier.php
    ├── Contracts/
    │   ├── Payload.php                 # what every payload DTO implements
    │   ├── KafkaProducer.php           # produce/flush/isEnabled/metrics
    │   └── DeliveryLogStore.php        # audit persistence
    ├── Payloads/
    │   ├── NoteCreated/                # NoteCreatedPayload + builder + value objects
    │   ├── PushBatch/                  # PushBatchPayload + builder
    │   ├── EmailBatch/                 # EmailBatchPayload + builder
    │   └── Priority.php                # enum: High | Normal
    ├── Kafka/
    │   ├── RdKafkaProducer.php         # lazy-connect rdkafka implementation
    │   └── NullProducer.php            # bound when notifier.enabled = false
    ├── Jobs/PublishNotificationJob.php # queued path
    ├── Logging/
    │   ├── LogEntry.php                # value object passed to the store
    │   ├── NotificationLog.php         # Eloquent model (default store)
    │   └── EloquentLogStore.php
    ├── Results/
    │   ├── PublishResult.php           # aggregate result
    │   ├── MessageResult.php           # per-message outcome
    │   └── MessageStatus.php           # enum: Published | Failed | Skipped
    ├── Testing/NotifierFake.php        # Notifier::fake()
    └── Exceptions/
        ├── InvalidPayloadException.php
        └── MissingRdKafkaException.php
```

Tooling mirrors `nadota`: `orchestra/testbench` + Pest, Pint, MIT license, GitHub repo under the `schoolaid` org, installed via composer like `schoolaid/nadota` is today.

## Component responsibilities

| Component | Responsibility | Depends on |
|---|---|---|
| Payload DTOs | Hold validated, immutable wire data; know their logical topic, partition key, headers, and array shape | nothing (pure PHP) |
| Builders | Fluent construction; **all validation happens in `build()`**; auto-fill `event_id`, `timestamp`, `trace_id` | DTOs |
| `NotifierManager` | Resolve logical topic → real topic (config); route sync vs queued; invoke producer; invoke log store; assemble `PublishResult` | `KafkaProducer`, `DeliveryLogStore`, config |
| `KafkaProducer` impls | Wire-level produce + flush; connection lifecycle; metrics | rdkafka ext (RdKafka impl only) |
| `PublishNotificationJob` | Carry serialized payloads through the queue to the manager's internal dispatch | `NotifierManager` |
| `DeliveryLogStore` impls | Persist one row per produced message | DB (Eloquent impl only) |
| `NotifierFake` | Capture instead of produce; assertions | nothing |

Each unit is independently testable: DTOs/builders need no framework, the manager takes producer + store as constructor contracts, and the rdkafka producer is the only class touching the extension.

## Data flow

```
App code
  │  PayloadBuilder::build() ──✗ InvalidPayloadException (contract violation, fail fast)
  ▼
Notifier::publish($payload)            Notifier::publishAsync($payload, delay?)
  │ (inline, same request)               │ dispatches PublishNotificationJob
  │                                      ▼ (queue: notifications, tries: 3)
  └────────────► NotifierManager::dispatch(payload[]) ◄────────────┘
                    │  per message:
                    │    topic  = config('notifier.topics.'.$payload->topicKey())  ──✗ LogicException (missing config key)
                    │    json   = json_encode($payload->toArray())  ──✗ JsonException → Failed result + audit entry, produce skipped, loop continues
                    │    KafkaProducer::produce(topic, key, json, headers)          (skipped → Skipped when disabled)
                    │
                    │  after the loop, once:
                    │    KafkaProducer::flush()              ← only when enabled and payloads is non-empty
                    │    DeliveryLogStore::record(entries)    ← single call with the whole batch, success AND failure
                    ▼
                 PublishResult { published[], failed[], skipped[] }
```

- `publish()` replaces admin's `SyncKafkaMessage` inline path (used when the audit row must exist before the HTTP response returns).
- `publishAsync()` replaces admin's `ProduceKafkaNotificationJob` path (default for fan-out-heavy flows like notes).
- `publishBatch(array $payloads)` produces many messages with a single flush — the per-`(user, language)` grouping admin does for permissions arrives here as N pre-built payloads.

## Error handling

| Failure | Behavior |
|---|---|
| Contract violation (missing field, bad enum, empty channel list…) | `build()` throws `InvalidPayloadException` listing **all** violations. Nothing reaches Kafka. |
| `ext-rdkafka` missing while `notifier.enabled = true` | `MissingRdKafkaException` on first produce attempt (lazy check, so the app boots fine without the extension when disabled). |
| Payload not JSON-encodable (malformed UTF-8, INF/NAN) | **No exception escapes the loop.** Caught per message (`JSON_THROW_ON_ERROR`); that message gets status `failed` with the `JsonException` message and an audit row with payload `{}`. `produce()` is never called for it; the rest of the batch continues. |
| Broker down / produce error | **No exception.** Failure captured per message, logged with status `failed`, surfaced in `PublishResult`. One bad message never aborts the rest of a batch. |
| `notifier.enabled = false` | `NullProducer` bound; messages recorded as `skipped`; result reports it. Fallback delivery (e.g. admin's legacy path) is the app's decision, driven by `PublishResult` or by checking `Notifier::isEnabled()` first. |
| Queued job exhausts retries | Standard Laravel failed-job handling; audit rows for the attempt exist with status `failed`. |

Rationale: this matches admin's proven philosophy ("a notification failure must never break the HTTP response") while making the outcome observable through `PublishResult` instead of a silent `false`.

## What deliberately stays out

- **Recipient resolution** — admin's resolvers/handlers walk app-specific Eloquent models; marketaid will have its own. The package receives finished recipient data in the builder.
- **Templates & localization of content** — apps pass final strings (admin keeps `NotificationTemplateResolver`).
- **Legacy delivery path** — admin's no-Kafka fallback (direct FCM/SMTP jobs) is app code and will stay there until retired.
- **Retry/backfill of lost notifications** — admin's `Resend/` services read the audit log; the package only guarantees the log rows exist (see [logging.md](logging.md)).
- **`sms_batch` / `whatsapp_batch` topics** — reserved in admin's config but have no active producer or contract today. YAGNI; the `Payload` contract makes adding them cheap later.
