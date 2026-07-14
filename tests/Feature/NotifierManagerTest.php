<?php

declare(strict_types=1);

use SchoolAid\Notifier\Contracts\KafkaProducer;
use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\Facades\Notifier;
use SchoolAid\Notifier\Kafka\NullProducer;
use SchoolAid\Notifier\NotifierManager;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;
use SchoolAid\Notifier\Tests\Doubles\FakeKafkaProducer;
use SchoolAid\Notifier\Tests\Doubles\FakeLogStore;

function pushPayload(int $userId = 12): Payload
{
    return PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId($userId)
        ->title('t')->devices(['d'])
        ->notificationType('x')->itemId(1)
        ->build();
}

function makeManager(?FakeKafkaProducer $producer = null, ?FakeLogStore $store = null): NotifierManager
{
    return new NotifierManager(
        $producer ?? new FakeKafkaProducer,
        $store ?? new FakeLogStore,
        app('config'),
    );
}

it('publishes one payload: resolves topic, produces, flushes once, logs published', function () {
    $producer = new FakeKafkaProducer;
    $store = new FakeLogStore;
    $payload = pushPayload();

    $result = makeManager($producer, $store)->publish($payload);

    expect($result->allPublished())->toBeTrue()
        ->and($producer->messages)->toHaveCount(1)
        ->and($producer->messages[0]['topic'])->toBe('notifications.push.batch')
        ->and($producer->messages[0]['key'])->toBe('456-12')
        ->and($producer->messages[0]['json'])->toBe(json_encode($payload->toArray(), JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES))
        ->and($producer->messages[0]['headers'])->toBe($payload->headers())
        ->and($producer->flushes)->toBe(1)
        ->and($store->entries)->toHaveCount(1)
        ->and($store->entries[0]->status)->toBe('published')
        ->and($store->entries[0]->schoolId)->toBe(42)
        ->and($store->entries[0]->eventId)->toBe($payload->eventId());
});

it('publishBatch flushes once for many payloads and preserves order', function () {
    $producer = new FakeKafkaProducer;

    $result = makeManager($producer)->publishBatch([pushPayload(1), pushPayload(2), pushPayload(3)]);

    expect($result->messages)->toHaveCount(3)
        ->and($producer->flushes)->toBe(1)
        ->and($result->messages[0]->payload->key())->toBe('456-1')
        ->and($result->messages[2]->payload->key())->toBe('456-3');
});

it('isolates per-message failures without aborting the batch', function () {
    $producer = new FakeKafkaProducer;
    $producer->failKeys = ['456-2'];
    $store = new FakeLogStore;

    $result = makeManager($producer, $store)->publishBatch([pushPayload(1), pushPayload(2), pushPayload(3)]);

    expect($result->published())->toHaveCount(2)
        ->and($result->failed())->toHaveCount(1)
        ->and($result->failed()[0]->payload->key())->toBe('456-2')
        ->and($result->failed()[0]->error)->not->toBeNull()
        ->and($store->entries)->toHaveCount(3)
        ->and($store->entries[1]->status)->toBe('failed');
});

it('skips every message when the producer is disabled, still logging them', function () {
    $producer = new FakeKafkaProducer;
    $producer->enabled = false;
    $store = new FakeLogStore;

    $result = makeManager($producer, $store)->publishBatch([pushPayload(1), pushPayload(2)]);

    expect($result->wasSkipped())->toBeTrue()
        ->and($producer->messages)->toBe([])          // short-circuit: produce never called
        ->and($producer->flushes)->toBe(0)
        ->and($store->entries)->toHaveCount(2)
        ->and($store->entries[0]->status)->toBe('skipped');
});

it('records a Failed result when a payload cannot be JSON-encoded, without aborting the batch', function () {
    $producer = new FakeKafkaProducer;
    $store = new FakeLogStore;

    $bad = PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(99)
        ->title("bad \xB1\x31 utf8")->devices(['d'])
        ->notificationType('x')->itemId(1)
        ->build();

    $result = makeManager($producer, $store)->publishBatch([pushPayload(1), $bad, pushPayload(3)]);

    expect($result->published())->toHaveCount(2)
        ->and($result->failed())->toHaveCount(1)
        ->and($result->failed()[0]->error)->toContain('JSON-encoded')
        ->and($producer->messages)->toHaveCount(2)
        ->and($producer->flushes)->toBe(1)
        ->and($store->entries)->toHaveCount(3)
        ->and($store->entries[1]->status)->toBe('failed');
});

it('throws LogicException for an unconfigured topic key', function () {
    config()->set('notifier.topics', []);

    makeManager()->publish(pushPayload());
})->throws(LogicException::class);

it('binds NullProducer and the manager singleton when disabled (default)', function () {
    expect(app(KafkaProducer::class))->toBeInstanceOf(NullProducer::class)
        ->and(app('schoolaid.notifier'))->toBeInstanceOf(NotifierManager::class)
        ->and(app('schoolaid.notifier'))->toBe(app(NotifierManager::class))
        ->and(app('schoolaid.notifier')->isEnabled())->toBeFalse();
});

it('resolves the manager through the facade', function () {
    expect(Notifier::isEnabled())->toBeFalse();
});
