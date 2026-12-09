# API Spec — Payloads & Builders

Namespace: `SchoolAid\Notifier\Payloads`. Pure PHP (no framework dependencies) so they're trivially unit-testable and safe to serialize into queued jobs.

## The `Payload` contract

```php
namespace SchoolAid\Notifier\Contracts;

interface Payload
{
    /** Logical topic key resolved via config('notifier.topics.<key>'), e.g. 'note_created_priority'. */
    public function topicKey(): string;

    /** Kafka partition key. */
    public function key(): string;

    /** Kafka headers, string => string. Empty array allowed. */
    public function headers(): array;

    /** Exact wire shape (snake_case). json_encode of this is what hits Kafka. */
    public function toArray(): array;

    /** Contract version this class implements, e.g. '1.0'. */
    public static function contractVersion(): string;

    /** Stable identifiers surfaced into the audit log. */
    public function eventId(): string;
    public function traceId(): string;
}
```

Implementations are `final` + `readonly`, constructed through their builder; the constructor is `public` for serialization but tagged `@internal` — treat the builder as the only supported entry point. They must round-trip `serialize()`/`unserialize()` cleanly for the queued path.

## Common builder behavior

- Fluent, one method per logical group; `build()` performs **all** validation and returns the payload.
- `build()` throws `InvalidPayloadException` carrying an array of *all* violations (`$e->errors(): array<string>`), not just the first.
- Auto-fill on `build()` when unset: `event_id` (UUID v4), `trace_id` (UUID v4), timestamps (now, ISO 8601). Explicit `->traceId($id)` exists on every builder — use it whenever one action emits multiple payloads.
- Builders are mutable and single-use; payloads are immutable.
- `Priority` enum: `SchoolAid\Notifier\Payloads\Priority::High|Normal` with `value` `'high'|'normal'`.

## `NoteCreatedPayload` — `Payloads\NoteCreated\`

Wire spec: [contracts/note-created.md](../contracts/note-created.md). One instance = one note × one student.

```php
$b = NoteCreatedPayload::builder()
    ->note(
        noteId: int, schoolId: int, title: string, fromName: string, content: string,
        subject: ?string = null,          // falls back to title
        important: bool = false,
        featuredImage: ?string = null, signature: ?string = null,
    )
    ->pushText(?array $title = null, ?array $body = null)  // localized maps ['es' => ..., 'en' => ...]; each independently optional
    ->channels(array $channels)                   // ['push','email'] — required
    ->recipient(studentId: int)                   // required
    ->pushUser(userId: int, language: string, devices: array)   // repeatable
    ->emailUser(userId: int, email: string)                      // repeatable
    ->attachment(filename: string, path: string, url: string)    // repeatable
    ->metadata(userId: int, scheduledAt: ?string = null, createdAt: ?string = null)  // author — required
    ->traceId(string) ->eventId(string) ->timestamp(string)      // optional overrides
    ->onPriorityTopic(bool)                        // override important-based routing
    ->build(): NoteCreatedPayload;
```

Specifics:

- `topicKey()` returns `'note_created_priority'` when routed priority (default: `important === true`, overridable via `onPriorityTopic()`), else `'note_created'`.
- `key()` = `(string) $studentId`. `headers()` = `['trace-id' => traceId]`.
- `toArray()` emits the exact nested shape from the contract doc: `version`, `event_type: 'note.created'`, `event_id`, `timestamp`, `note{}`, `recipient{}`, `attachments[]`, `metadata{}`.
- Validation: contract doc rules 1–4 (channels subset + per-channel recipient requirements).

## `PushBatchPayload` — `Payloads\PushBatch\`

Wire spec: [contracts/push-batch.md](../contracts/push-batch.md). One instance = one user × one language group.

```php
$b = PushBatchPayload::builder()
    ->schoolId(int) ->studentId(int) ->userId(int)
    ->title(string)                                // pre-localized
    ->body(?string) ->imageUrl(?string)            // optional
    ->devices(array $fcmTokens)                    // non-empty
    ->priority(Priority) 
    ->noteId(?int)                                 // optional — omitted from JSON when null
    ->notificationType(string) ->itemId(string|int) // → data map (itemId stringified)
    ->data(array $extra)                           // optional extra entries, scalars cast to string
    ->traceId(string) ->eventId(string)
    ->build(): PushBatchPayload;
```

Specifics:

- `topicKey()` = `'push_batch'`; `key()` = `"{$studentId}-{$userId}"`.
- `headers()` = `['trace-id' => ..., 'school-id' => (string) schoolId, 'priority' => priority->value]`.
- `data` in `toArray()` always contains `notification_type`, `item_id`, `student_id` (auto) plus extras.

## `EmailBatchPayload` — `Payloads\EmailBatch\`

Wire spec: [contracts/email-batch.md](../contracts/email-batch.md). One instance = one destination address.

```php
$b = EmailBatchPayload::builder()
    ->schoolId(int) ->studentId(int)               // studentId: 0 = "no student" convention
    ->userId(int) ->email(string)
    ->subject(string) ->content(string)            // final, non-empty
    ->fromName(?string) ->featuredImage(?string) ->signature(?string)
    ->attachment(filename: string, url: string)    // repeatable — note: no `path` on this topic
    ->priority(Priority)
    ->noteId(?int)                                 // optional — omitted when null
    ->traceId(string) ->eventId(string)
    ->build(): EmailBatchPayload;
```

Specifics:

- `topicKey()` = `'email_batch'`; `key()` = `"{$studentId}-{$userId}-email"`.
- `headers()` same derivation as `PushBatchPayload`.

## Adding a new payload class (future topics)

1. Write/obtain the canonical schema in the Go repo first; vendor it.
2. New folder under `Payloads/`, implement `Payload`, builder with full validation.
3. Add the logical topic key to `config/notifier.php` + [configuration.md](../configuration.md).
4. Contract test against the vendored schema ([testing.md](../testing.md)).
5. Producer-side contract doc under `docs/contracts/`.

Nothing in the manager, producer, job, or log store changes — they only know the `Payload` interface.
