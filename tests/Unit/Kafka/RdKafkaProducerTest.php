<?php

declare(strict_types=1);

use SchoolAid\Notifier\Exceptions\MissingRdKafkaException;
use SchoolAid\Notifier\Kafka\RdKafkaProducer;

function producerConfig(): array
{
    return [
        'brokers' => '127.0.0.1:19092',   // deliberately unreachable
        'producer' => [
            'compression.type' => 'snappy',
            'enable.idempotence' => true,
            'message.timeout.ms' => 1000,
        ],
    ];
}

it('constructs without the extension and without connecting', function () {
    $p = new RdKafkaProducer(producerConfig());

    expect($p->isEnabled())->toBeTrue()
        ->and($p->metrics())->toBe(['produced' => 0, 'failed' => 0]);
});

it('throws MissingRdKafkaException on first produce when the extension is absent', function () {
    $p = new RdKafkaProducer(producerConfig());
    $p->produce('t', 'k', '{}', []);
})->throws(MissingRdKafkaException::class)
    ->skip(extension_loaded('rdkafka'), 'ext-rdkafka IS installed; the missing-extension path cannot run');

it('flush before any produce returns zero pending', function () {
    $p = new RdKafkaProducer(producerConfig());

    expect($p->flush(100))->toBe(0);
});

it('enqueues to an unreachable broker without throwing and counts the produce', function () {
    $p = new RdKafkaProducer(producerConfig());

    $ok = $p->produce('notifications.push.batch', 'k', '{"a":1}', ['trace-id' => 'x']);

    expect($ok)->toBeTrue()                       // enqueue succeeds; delivery fails later
        ->and($p->metrics()['produced'])->toBe(1);
})->skip(! extension_loaded('rdkafka'), 'ext-rdkafka not installed');
