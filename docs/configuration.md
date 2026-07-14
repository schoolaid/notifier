# Configuration Reference — `config/notifier.php`

Publishable via `php artisan vendor:publish --tag=notifier-config`. Per SchoolAid convention, prefer setting values **in the published config file** over adding new `.env` vars; the env keys below exist for the values that genuinely differ per environment.

```php
return [

    // Master switch. Off = NullProducer bound, publishes recorded as `skipped`.
    'enabled' => env('NOTIFIER_ENABLED', false),

    // Comma-separated broker list.
    'brokers' => env('NOTIFIER_KAFKA_BROKERS', 'localhost:9092'),

    // Logical topic key => real topic name. Payload classes reference the keys,
    // never the names. Override per environment when topics are prefixed/renamed.
    'topics' => [
        'note_created'          => 'notifications.note.created',
        'note_created_priority' => 'notifications.note.created.priority',
        'push_batch'            => 'notifications.push.batch',
        'email_batch'           => 'notifications.email.batch',
    ],

    // Native librdkafka producer properties (real dotted keys, passed through as-is).
    // Values copied verbatim from schoolaid-admin's production tuning
    // (schoolaid-admin/config/kafka.php 'producer' block, checked 2026-07-13).
    // Note: metadata.broker.list is NOT set here — RdKafkaProducer injects it from 'brokers'.
    'producer' => [
        'compression.type'                       => 'snappy',
        'enable.idempotence'                     => true,
        'acks'                                   => 'all',
        'retries'                                => 3,
        'max.in.flight.requests.per.connection'  => 5,
        'linger.ms'                              => 20,
        'batch.num.messages'                     => 10000,
        'queue.buffering.max.kbytes'             => 16384,   // 16MB
        'request.timeout.ms'                     => 30000,
        'message.timeout.ms'                     => 60000,
        'client.id'                              => env('NOTIFIER_CLIENT_ID', 'schoolaid-notifier'),
        'security.protocol'                      => env('NOTIFIER_KAFKA_SECURITY_PROTOCOL', 'PLAINTEXT'),
    ],

    // Milliseconds the manager waits on flush() after a dispatch loop.
    'flush_timeout_ms' => 10000,

    // Queued path (publishAsync).
    'queue' => [
        'connection' => null,             // null = app default connection
        'queue'      => 'notifications',
        'tries'      => 3,
        'backoff'    => [10, 60, 300],
    ],

    // Audit log (see logging.md).
    'logging' => [
        'enabled' => true,
        'table'   => 'notification_logs',
        'chunk'   => 500,                 // insert chunk size
    ],
];
```

## Notes for implementers

- **`producer` keys are native rdkafka dotted keys**, not snake_case. Admin's docs call out that a previous doc rewrite got this wrong — don't normalize them.
- The `topics` map is the only place real topic names exist. `NotifierManager` throws `LogicException` on a missing key (misconfiguration, not runtime weather).
- `NOTIFIER_*` env names are deliberately distinct from admin's existing `KAFKA_*` so both systems can coexist in schoolaid-admin during migration (see [migration/schoolaid-admin.md](migration/schoolaid-admin.md)).
- No `rollout`/`dual_write` scaffolding: admin has an inert `kafka.rollout` block nothing reads — a documented mistake, don't replicate it. Add flags only when code reads them.

## Environment variables summary

| Var | Default | Purpose |
|---|---|---|
| `NOTIFIER_ENABLED` | `false` | Master switch |
| `NOTIFIER_KAFKA_BROKERS` | `localhost:9092` | Broker list |
| `NOTIFIER_CLIENT_ID` | `schoolaid-notifier` | Kafka client id — set per app (`schoolaid-admin`, `marketaid`) so broker-side metrics distinguish producers |
| `NOTIFIER_KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | Broker security protocol |

Everything else is config-file-only by design.
