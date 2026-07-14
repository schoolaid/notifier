# Kafka Layer

The only part of the package touching `ext-rdkafka`. Everything else sees `Contracts\KafkaProducer`.

## `Contracts\KafkaProducer`

```php
interface KafkaProducer
{
    /**
     * Produce one message. Returns true on enqueue success, false on failure.
     * MUST NOT throw for broker/enqueue errors; MAY throw MissingRdKafkaException
     * on first call if the extension is absent while enabled.
     *
     * @param array<string,string> $headers
     */
    public function produce(string $topic, string $key, string $json, array $headers): bool;

    /** Block until outstanding messages are delivered or timeout. Returns count still pending. */
    public function flush(int $timeoutMs): int;

    public function isEnabled(): bool;

    /** Counters since boot: produced, failed. For ops/debug endpoints. */
    public function metrics(): array;
}
```

Error reporting contract: `produce()` returning `false` is what the manager translates into `MessageResult::Failed`. Messages still pending after `flush()` cannot be attributed to a specific payload, so the manager logs a warning with the pending count and the producer's delivery-report callback counts them in `metrics()['failed']` — they are NOT retroactively marked failed in results or audit rows.

## `Kafka\RdKafkaProducer`

- **Lazy connection.** The `RdKafka\Producer` instance is created on **first `produce()`**, not in the constructor and never at service-provider boot. This deliberately fixes schoolaid-admin's known problem where `KafkaProducer` connects in its constructor and the provider resolves it every request, opening a connection per boot. The delivery-report callback and topic handles are cached after first use.
- Missing extension: constructor is safe; first `produce()` throws `MissingRdKafkaException` with an actionable message. (`composer.json` lists `ext-rdkafka` under `suggest`, so CI and non-producing apps install cleanly.)
- Config: `metadata.broker.list` from `notifier.brokers`, plus the `notifier.producer` map passed through verbatim (native dotted keys).
- Graceful failure: broker unreachable → rdkafka queues locally until `message.timeout.ms`, then the delivery report fires as failure. `produce()` returns `true` as soon as the message is enqueued, *before* any delivery report — it does not reflect eventual delivery success. `flush()` returns the count of messages still pending, not a delivery outcome either. Only the delivery-report callback (`metrics()['failed']` plus a warning log) reflects an actual delivery failure. No exceptions either way.
- `flush($timeoutMs)` called once per dispatch loop by the manager (`notifier.flush_timeout_ms`), **not** per message — batching efficiency comes from linger + single flush.
- Octane/long-running safety: one producer instance per worker process is fine; do not register shutdown flushes that assume request lifecycle. The manager's explicit flush is the guarantee.

## `Kafka\NullProducer`

Bound when `notifier.enabled = false`.

- `produce()` returns `false` without side effects; `isEnabled()` returns `false`; `flush()` returns `0`.
- The manager checks `isEnabled()` **before** the dispatch loop and short-circuits every message to `MessageResult::Skipped` (it does not interpret NullProducer's `false` as a failure).
- Keeps local dev and tests working with zero Kafka infrastructure.

## Metrics

`metrics()` returns at least `['produced' => int, 'failed' => int]` per worker process. No persistence, no Prometheus dependency — apps expose it however they like. (Admin's current producer has `getMetrics()`; this is its equivalent.)

## What NOT to build

- No consumer support. This package is producer-only, permanently — the consumer is the Go service.
- No `produceBatch()` on the interface — batching is the manager's loop + single flush; rdkafka's internal queue does the rest.
- No transactional producer (`transactional.id`). Idempotence on, transactions unnecessary for this pipeline.
- No topic auto-creation. Topics are provisioned by infra (see `schoolaid-iac`); `auto.create.topics.enable` assumptions are forbidden.
