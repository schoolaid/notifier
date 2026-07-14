# Audit Logging

Every message that goes through the manager leaves exactly one row per dispatch attempt — published, failed, or skipped. This is the package's equivalent of admin's `notification_push_log`: the only record that "we tried to send this", and the substrate any retry/backfill tooling reads.

## `Contracts\DeliveryLogStore`

```php
interface DeliveryLogStore
{
    /**
     * Persist one row per entry. Implementations MUST NOT throw —
     * a logging failure must never turn a successful produce into an error.
     *
     * @param list<LogEntry> $entries
     */
    public function record(array $entries): void;
}

final readonly class LogEntry
{
    public string  $eventId;
    public string  $traceId;
    public string  $topic;          // real topic name (post-config resolution)
    public string  $partitionKey;
    public string  $payloadJson;    // exact bytes sent (or that would have been sent)
    public string  $status;         // 'published' | 'failed' | 'skipped'
    public ?string $error;
    public ?int    $schoolId;       // extracted from payload headers/fields when present
    public string  $occurredAt;     // ISO 8601
}
```

**`record()` must never throw.** A logging failure is reported to the Laravel log channel and swallowed — audit is important, but it must not turn a successful Kafka produce into a user-facing error. (Same trade-off admin made.)

## Default implementation — `Logging\EloquentLogStore`

Writes to the `notification_logs` table (name from `notifier.logging.table`) in chunks of `notifier.logging.chunk` (default 500, matching admin's proven insert chunking). Disabled entirely when `notifier.logging.enabled = false`.

### Migration (publishable, tag `notifier-migrations`)

| Column | Type | Notes |
|---|---|---|
| `id` | bigIncrements | |
| `event_id` | string(64), index | Retried job attempts share it — dedupe key for readers |
| `trace_id` | string(64), index | Groups one logical send |
| `topic` | string, index | |
| `partition_key` | string | |
| `payload` | json | Exact produced JSON |
| `status` | string (enum-ish), index | `published` / `failed` / `skipped` |
| `error` | text, nullable | |
| `school_id` | unsignedBigInteger, nullable, index | For per-school ops queries |
| `occurred_at` | timestamp | |
| `created_at` | timestamp | No `updated_at` — rows are append-only |

`Logging\NotificationLog` is a plain Eloquent model over this table (read-side convenience for apps; the store itself uses bulk inserts, not the model).

### Payload storage vs. the OOM lesson

Rows store the full payload JSON deliberately — that's what makes backfill possible. Two guardrails, learned from the audit-log OOM incident on the backend pods:

1. **Readers must chunk.** Any tooling reading this table (backfill, reports) must `lazyById()`/chunk — never hydrate unbounded row sets with json payloads into memory.
2. **Retention is the app's job.** The package ships the table; it does not prune it. Document a retention command in the consuming app (admin currently keeps `notification_push_log` growth in check operationally).

## Rebinding for migration

schoolaid-admin can keep writing to its existing `notification_push_log` during migration by binding its own store in a service provider:

```php
$this->app->singleton(DeliveryLogStore::class, NotificationPushLogStore::class);
```

where the app-side class maps `LogEntry` fields onto the legacy columns. This keeps admin's `Resend/` backfill handlers working unchanged until they're ported. Details in [migration/schoolaid-admin.md](migration/schoolaid-admin.md).
