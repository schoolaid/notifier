# Producer Contract — `email.batch` (direct mode)

Direct production to the email delivery topic, skipping note fan-out. One message **per email recipient**. Used today by schoolaid-admin for permission status emails to family, staff CC copies of notes, QR access emails, medical form emails, and password resets.

Canonical schema: `schoolaid-notifications/docs/contracts/internal/email-batch/` (labeled "internal" there — see the open point in [contracts/README.md](README.md)). Vendored copy: `resources/schemas/email-batch.schema.json`. Package class: `EmailBatchPayload`.

## Topic and key

| | |
|---|---|
| Topic | `notifications.email.batch` (config key `email_batch`) |
| Partition key | `{student_id}-{user_id}-email` (e.g. `"7391-501-email"`) |

Same key-format note as [push-batch.md](push-batch.md): standardize on the fan-out format.

## Headers (required in direct mode)

Same three as `push.batch`, derived from payload fields: `trace-id`, `school-id` (string), `priority`.

## Delivery caveat

The Go email consumer **only runs when SMTP is configured** on the service (`SMTP_HOST`/`SMTP_USERNAME`). Messages produced while it's off sit in the topic until it starts. That's an ops concern, not a producer one, but worth knowing when "emails aren't arriving".

## Payload shape

| Field | Type | Required | Auto | Notes |
|---|---|---|---|---|
| `event_id` | string | ✓ | ✓ (UUID v4) | |
| `trace_id` | string | ✓ | ✓ (UUID v4) | Share across one logical send |
| `note_id` | int | schema ✓ / **see open point below** | | Only meaningful for note-derived emails |
| `school_id` | int | ✓ | | |
| `student_id` | int | ✓ | | See semantics note below |
| `user_id` | int | ✓ | | Recipient |
| `email` | string | ✓ | | Destination address |
| `from_name` | string | | | Sender display name; optional per schema (worker behavior when omitted is not documented — send it when you have one) |
| `subject` | string | ✓ | | Must be non-empty — there is no title fallback on this topic (fan-out resolves it before producing; direct producers must too) |
| `content` | string | ✓ | | Final HTML body |
| `featured_image` | string\|null | | | URL |
| `signature` | string | | | |
| `attachments[]` | array | | | Key omitted from the JSON entirely when there are no attachments |
| `attachments[].filename` | string | ✓ | | |
| `attachments[].url` | string | ✓ | ✓ (entries with empty `url` rejected) | Signed URL |
| `priority` | string | ✓ | ✓ (`"normal"`) | `Priority` enum |

Note (vs. `note.created` attachments): no `path` field on this topic — only `filename` + `url`.

### `student_id` semantics in non-student emails

Some direct emails have no natural student (password reset to a `UserEmail`, staff CC copies, access QR to a provider). Admin's current payloads still carry a `student_id`-shaped field with varying semantics. Decision: `student_id` stays **required** (schema says so and the partition key needs it); when no student applies, senders pass `0`. Document the convention, don't invent per-caller meanings.

> **Open point:** confirm the Go delivery worker and downstream reporting treat `student_id = 0` as "no student" acceptably (it already receives Go zero-values when fields are omitted, so this matches existing behavior). Close it by stating the convention in the Go repo's contract doc when reconciling the `note_id` point.

## Validation rules (`build()` throws `InvalidPayloadException`)

1. Required fields present and typed.
2. `email` syntactically valid.
3. `subject` and `content` non-empty.
4. Every attachment has non-empty `filename` and `url` (drop-before-build is the caller's job; the builder rejects rather than silently filters).
5. `priority` ∈ `{high, normal}`.

## Producer responsibilities the schema can't express

- **Per-recipient expansion is yours** — one payload per destination address, shared `trace_id`.
- **`subject`/`content` are final** — resolved, localized, no placeholders.
- **Signed URLs** must outlive queue latency (≥ 60 min, same rule as note attachments).

## Open point — `note_id` requiredness

Identical situation to [push-batch.md](push-batch.md): schema says required, admin omits it for non-note emails, Go zero-values it. Package decision: optional in the builder, omitted from JSON when absent. Close by making it optional in the Go schema and re-vendoring (patch the vendored copy until then).
