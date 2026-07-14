# Producer Contract — `push.batch` (direct mode)

Direct production to the push delivery topic, skipping note fan-out. One message **per user per language group** — the producer has already resolved recipients and localized the text. Used today by schoolaid-admin for permissions, permission status changes, calendar events, ECA authorizations, medical forms, and attendance.

Canonical schema: `schoolaid-notifications/docs/contracts/internal/push-batch/` (labeled "internal" there — see the open point in [contracts/README.md](README.md)). Vendored copy: `resources/schemas/push-batch.schema.json`. Package class: `PushBatchPayload`.

## Topic and key

| | |
|---|---|
| Topic | `notifications.push.batch` (config key `push_batch`) |
| Partition key | `{student_id}-{user_id}` (e.g. `"7391-501"`) |

> Key note: the Go fan-out uses `{student_id}-{user_id}`; admin's direct producers historically keyed by `student_id` alone. The consumer doesn't rely on the key, but the package standardizes on the fan-out format so both producers of this topic look identical on the wire.

## Headers (required in direct mode)

Derived by the payload class from its own fields — callers never set them:

| Header | Value |
|---|---|
| `trace-id` | = payload `trace_id` |
| `school-id` | = payload `school_id`, as string |
| `priority` | = payload `priority` (`"high"` \| `"normal"`) |

## Payload shape

| Field | Type | Required | Auto | Notes |
|---|---|---|---|---|
| `event_id` | string | ✓ | ✓ (UUID v4) | Unique per message |
| `trace_id` | string | ✓ | ✓ (UUID v4) | Share across one logical send (see below) |
| `note_id` | int | schema ✓ / **see open point** | | Only meaningful for note-derived pushes |
| `school_id` | int | ✓ | | |
| `student_id` | int | ✓ | | |
| `user_id` | int | ✓ | | Recipient (admin semantics: `user_email.id`) |
| `title` | string | ✓ | | **Pre-localized** — producer picks the language per device group |
| `body` | string | | | Title-only push when omitted |
| `image_url` | string\|null | | | |
| `priority` | string | ✓ | ✓ (`"normal"`) | `Priority` enum |
| `devices[]` | array<string> | ✓ | | FCM tokens, non-empty |
| `data` | map<string,string> | ✓ | partially | Open string→string map; see below |

### The `data` map

Always contains at least these three keys (string-valued):

| Key | Content | Set by |
|---|---|---|
| `notification_type` | Domain type, e.g. `"note"`, `"student_permission_created"` | caller (required builder arg) |
| `item_id` | ID of the domain entity, stringified | caller (required builder arg) |
| `student_id` | Stringified copy of the top-level `student_id` | builder, automatically |

Callers may add extra entries; the delivery worker treats `data` as an open map and forwards it to FCM. All values MUST be strings (FCM requirement) — the builder casts scalars and rejects anything else.

## Validation rules (`build()` throws `InvalidPayloadException`)

1. Required fields present and typed; `devices` non-empty.
2. `priority` ∈ `{high, normal}` (enforced by the `Priority` enum).
3. `data` values all strings after scalar casting; `notification_type` and `item_id` non-empty.
4. `title` non-empty.

## Producer responsibilities the schema can't express

- **Per-(user, language) expansion is yours.** A parent with Spanish and English devices gets two messages with the same `trace_id`, different `event_id`, localized `title`/`body`, and each message carrying only that language group's tokens (this is admin's proven pattern for permissions).
- **One `trace_id` per logical send** — e.g. one permission approval that notifies 3 users in 2 languages = up to 6 messages, one shared `trace_id`.
- **Localization happens before the builder.** Unlike `note.created` (localized maps, consumer picks), this topic carries final strings.

## Open point — `note_id` requiredness

The Go schema marks `note_id` **required**, but schoolaid-admin's permission pushes have omitted it for years and the delivery worker handles them fine (Go zero-values missing fields on unmarshal). Decision for this package: `note_id` is **optional** in the builder; when absent it is **omitted** from the JSON (not sent as `0`).

**Action to close:** change `note_id` to optional in the Go repo's `push-batch/schema.json` (reflecting reality), then re-vendor. Until then, the vendored schema used by contract tests must be locally patched to `note_id: optional` — leave a comment in the vendored file noting the divergence.
