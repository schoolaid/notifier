# Producer Contract — `note.created`

Entry point of the note notification pipeline. One message **per note per student**; the Go fan-out handler expands it into per-user `push.batch` / `email.batch` messages.

Canonical schema: `schoolaid-notifications/docs/contracts/external/note-created/` (README, `schema.json`, examples). Vendored copy: `resources/schemas/note-created.schema.json`. Package class: `NoteCreatedPayload` (`version = "1.0"`).

## Topic selection (producer decision)

| Condition | Topic |
|---|---|
| `note.important = false` | `notifications.note.created` |
| `note.important = true` | `notifications.note.created.priority` |

Topic choice is **not encoded in the payload** — the priority topic exists purely so urgent notes skip the normal topic's backlog (dedicated consumer group). The builder defaults to routing by `important` (matching schoolaid-admin's current behavior) and exposes an explicit override for the edge case of an important note that shouldn't jump the queue:

```php
->important(true)                      // sets note.important AND routes to .priority
->onPriorityTopic(false)               // optional override of the routing only
```

This resolves the "assumption to confirm" left open in the Go repo's contract doc: yes, the producer decides the topic; `note.important` additionally drives the `priority` header the fan-out sets downstream.

## Partition key

`(string) $studentId`. The consumer does not rely on the key (documented producer-defined); we standardize on `student_id` because that's what admin already sends and it keeps a student's notes ordered within a partition.

## Headers

None are read by the fan-out consumer — all context travels in the payload (`metadata.trace_id`, `note.school_id`). The package sets `trace-id` anyway for uniformity with the other topics and for DLQ forensics; consumers ignore it.

## Payload shape

Field-by-field spec, aligned with the canonical schema. "Auto" = the builder fills it when not provided.

| Field | Type | Required | Auto | Notes |
|---|---|---|---|---|
| `version` | string | ✓ | ✓ (`"1.0"`) | Pinned by the payload class, not caller-settable |
| `event_type` | string | ✓ | ✓ (`"note.created"`) | Constant |
| `event_id` | string | ✓ | ✓ (UUID v4) | Idempotency key, unique per message |
| `timestamp` | string | ✓ | ✓ (now, ISO 8601) | |
| `note.note_id` | int | ✓ | | |
| `note.school_id` | int | ✓ | | |
| `note.title` | string | ✓ | | |
| `note.subject` | string | ✓ | ✓ (falls back to `title`) | Email subject; consumer also applies this fallback, but we send it resolved |
| `note.from_name` | string | ✓ | | |
| `note.push_title` | map<string,string> | | | Localized, e.g. `{"es": "...", "en": "..."}`. Consumer falls back `user language → "es" → note.title` |
| `note.push_body` | map<string,string> | | | Consumer falls back `user language → "es" → ""` |
| `note.content` | string | ✓ | | Email HTML body |
| `note.important` | bool | ✓ | ✓ (`false`) | Drives downstream `priority` header and (by default) topic routing |
| `note.featured_image` | string\|null | | | URL |
| `note.signature` | string\|null | | | |
| `note.channels` | array<string> | ✓ | | Non-empty subset of `["push", "email"]` — see validation |
| `recipient.student_id` | int | ✓ | | |
| `recipient.users[]` | array | ✓ (may be empty) | ✓ (`[]`) | Push recipients |
| `recipient.users[].user_id` | int | ✓ | | |
| `recipient.users[].language` | string | ✓ | | `"es"`, `"en"`, … |
| `recipient.users[].devices[]` | array<string> | ✓ | | FCM tokens |
| `recipient.email_users[]` | array | | ✓ (`[]`) | Email recipients |
| `recipient.email_users[].user_id` | int | ✓ | | |
| `recipient.email_users[].email` | string | ✓ | | |
| `attachments[]` | array | ✓ (may be empty) | ✓ (`[]`) | |
| `attachments[].filename` | string | ✓ | | |
| `attachments[].path` | string | ✓ | | Storage path (kept for parity; fan-out only forwards `url`) |
| `attachments[].url` | string | ✓ | | Signed URL. Entries with empty `url` are dropped by fan-out, not forwarded broken |
| `metadata.trace_id` | string | ✓ | ✓ (UUID v4) | |
| `metadata.user_id` | int | ✓ | | Author/actor of the note |
| `metadata.created_at` | string | ✓ | ✓ (now, ISO 8601) | |
| `metadata.scheduled_at` | string\|null | | | |

## Validation rules (`build()` throws `InvalidPayloadException`)

1. All required fields above present and correctly typed.
2. `channels` non-empty and ⊆ `{push, email}`.
3. `channels` contains `push` → `recipient.users` non-empty, each user has ≥ 1 device token.
4. `channels` contains `email` → `recipient.email_users` non-empty, each entry a syntactically valid email.

Rules 3–4 are **stricter than the consumer**, which tolerates an enabled channel with an empty list by producing zero deliveries. A payload like that is always a producer bug (you asked for a channel and nobody gets it), so the package fails fast instead. Building a payload with `users` populated but `push` absent from `channels` is *valid* — the consumer ignores the list — but the builder emits nothing for it, so don't rely on that shape.

## Producer responsibilities the schema can't express

- **One payload per student.** A note to 30 students = 30 `publish` calls (use `publishBatch`). Share one `trace_id` across them.
- **Signed URLs** for `attachments[].url` and `featured_image` must outlive queue latency; admin uses 60-minute expiry for the Kafka path — treat that as the minimum.
- **Content is final.** No template placeholders; the consumer sends `content` as-is via email.

## Examples

Canonical examples live in the Go repo (`examples/push-and-email.json`, `push-only.json`, `email-only.json`) and are vendored next to the schema for contract tests. Keep them in sync with the schema when re-vendoring.
