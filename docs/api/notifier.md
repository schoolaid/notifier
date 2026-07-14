# API Spec — NotifierManager, Facade, Job, Results

Namespace: `SchoolAid\Notifier`. The manager is the only orchestrator; the facade and the job are thin skins over it.

## `NotifierManager`

Registered as a singleton, constructor-injected with `Contracts\KafkaProducer`, `Contracts\DeliveryLogStore`, and config.

```php
final class NotifierManager
{
    /** Inline produce (blocking, same request). Sync-path equivalent of admin's SyncKafkaMessage. */
    public function publish(Payload $payload): PublishResult;

    /** Inline produce of many payloads with a single flush at the end. */
    public function publishBatch(array $payloads): PublishResult;   // list<Payload>

    /** Queued produce via PublishNotificationJob. Returns void — outcome lands in the audit log. */
    public function publishAsync(Payload|array $payloads, ?int $delaySeconds = null): void;

    /** True when notifier.enabled and a real producer is bound. For app-side fallback decisions. */
    public function isEnabled(): bool;
}
```

### Internal dispatch (shared by all paths)

For each payload, in order:

1. Resolve topic: `config('notifier.topics.' . $payload->topicKey())` — missing key throws `LogicException` (config bug, not a runtime condition).
2. `KafkaProducer::produce(topic, $payload->key(), json_encode($payload->toArray()), $payload->headers())`.
3. Build a `MessageResult` (`published` on success, `failed` with error string, `skipped` when producer disabled).
4. After the loop: single `KafkaProducer::flush()`, then `DeliveryLogStore::record()` with **all** entries (success and failure — see [logging.md](../logging.md)).

A produce failure never throws and never stops the loop. Order of payloads is preserved in results.

## `Facades\Notifier`

Standard Laravel facade over the singleton, plus the testing swap:

```php
Notifier::publish($payload);
Notifier::publishBatch($payloads);
Notifier::publishAsync($payload, delaySeconds: 300);
Notifier::isEnabled();
Notifier::fake();                 // binds Testing\NotifierFake — see testing.md
```

## `Jobs\PublishNotificationJob`

- Properties: `list<Payload> $payloads` (payloads are serializable by design).
- Queue: connection/queue/tries from `config('notifier.queue')` — defaults `null` connection (app default), queue `notifications`, `tries = 3`, `backoff = [10, 60, 300]`.
- `handle(NotifierManager $manager)`: calls the manager's internal dispatch (same code path as `publish`). Retries re-produce **all** payloads of the job with the same `event_id`s — the consumer side is idempotent-keyed by `event_id`, and duplicate audit rows for retried attempts are acceptable (they share `event_id`, so they're groupable).
- `failed(Throwable $e)`: log via the standard Laravel channel; audit rows already recorded per attempt.

## Results — `Results\`

```php
final readonly class MessageResult
{
    public Payload $payload;
    public string  $topic;
    public MessageStatus $status;      // enum: Published | Failed | Skipped
    public ?string $error;             // producer error when Failed
}

final readonly class PublishResult
{
    /** @var list<MessageResult> */ public array $messages;

    public function allPublished(): bool;
    public function published(): array;   // list<MessageResult>
    public function failed(): array;
    public function skipped(): array;
    public function wasSkipped(): bool;   // true iff every message was skipped (producer disabled)
}
```

Apps that need a fallback (e.g. admin's legacy path during migration) branch on `wasSkipped()` / `failed()` instead of a bare `false`.

## Service provider — `NotifierServiceProvider`

- `mergeConfigFrom` + publishes `config/notifier.php` (tag `notifier-config`) and the migration (tag `notifier-migrations`).
- Bindings:
  - `Contracts\KafkaProducer` → `Kafka\RdKafkaProducer` when `config('notifier.enabled')`, else `Kafka\NullProducer` (singleton either way).
  - `Contracts\DeliveryLogStore` → `Logging\EloquentLogStore` unless the app rebinds (see [logging.md](../logging.md)).
  - `NotifierManager` singleton; facade accessor `'schoolaid.notifier'`.
- **No work in `boot()` beyond publishing** — no connection is opened at boot (fixes admin's connect-per-request problem; see [kafka.md](../kafka.md)).
- Auto-discovered via `extra.laravel.providers` (same pattern as nadota).

## Usage patterns

```php
// Sync — audit row must exist before the HTTP response (permissions, status changes)
$result = Notifier::publishBatch($pushPayloads);
if ($result->wasSkipped()) { /* app decides: legacy fallback / ignore */ }

// Async — fan-out heavy flows (notes): one payload per student, shared trace_id
Notifier::publishAsync($notePayloads, delaySeconds: $note->delayMinutes * 60);
```
