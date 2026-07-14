<?php

declare(strict_types=1);

return [

    // Master switch. Off = NullProducer bound, publishes recorded as `skipped`.
    'enabled' => env('NOTIFIER_ENABLED', false),

    // Comma-separated broker list.
    'brokers' => env('NOTIFIER_KAFKA_BROKERS', 'localhost:9092'),

    // Logical topic key => real topic name. Payload classes reference the keys, never the names.
    'topics' => [
        'note_created'          => 'notifications.note.created',
        'note_created_priority' => 'notifications.note.created.priority',
        'push_batch'            => 'notifications.push.batch',
        'email_batch'           => 'notifications.email.batch',
    ],

    // Native librdkafka producer properties (real dotted keys, passed through as-is).
    // Values copied verbatim from schoolaid-admin's production tuning (checked 2026-07-13).
    // metadata.broker.list is NOT set here — RdKafkaProducer injects it from 'brokers'.
    'producer' => [
        'compression.type'                      => 'snappy',
        'enable.idempotence'                    => true,
        'acks'                                  => 'all',
        'retries'                               => 3,
        'max.in.flight.requests.per.connection' => 5,
        'linger.ms'                             => 20,
        'batch.num.messages'                    => 10000,
        'queue.buffering.max.kbytes'            => 16384,
        'request.timeout.ms'                    => 30000,
        'message.timeout.ms'                    => 60000,
        'client.id'                             => env('NOTIFIER_CLIENT_ID', 'schoolaid-notifier'),
        'security.protocol'                     => env('NOTIFIER_KAFKA_SECURITY_PROTOCOL', 'PLAINTEXT'),
    ],

    // Milliseconds the manager waits on flush() after a dispatch loop.
    'flush_timeout_ms' => 10000,

    // Queued path (publishAsync).
    'queue' => [
        'connection' => null,
        'queue'      => 'notifications',
        'tries'      => 3,
        'backoff'    => [10, 60, 300],
    ],

    // Audit log (see docs/logging.md).
    'logging' => [
        'enabled' => true,
        'table'   => 'notification_logs',
        'chunk'   => 500,
    ],
];
