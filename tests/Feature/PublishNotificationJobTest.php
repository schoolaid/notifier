<?php

declare(strict_types=1);

use Illuminate\Support\Facades\Queue;
use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\Facades\Notifier;
use SchoolAid\Notifier\Jobs\PublishNotificationJob;
use SchoolAid\Notifier\NotifierManager;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;
use SchoolAid\Notifier\Tests\Doubles\FakeKafkaProducer;
use SchoolAid\Notifier\Tests\Doubles\FakeLogStore;

function asyncPayload(): Payload
{
    return PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->title('t')->devices(['d'])
        ->notificationType('x')->itemId(1)
        ->build();
}

it('publishAsync pushes the job onto the configured queue', function () {
    Queue::fake();

    Notifier::publishAsync(asyncPayload());

    Queue::assertPushedOn('notifications', PublishNotificationJob::class, function (PublishNotificationJob $job) {
        return count($job->payloads) === 1
            && $job->tries === 3
            && $job->backoff === [10, 60, 300]
            && $job->delay === null;
    });
});

it('publishAsync accepts arrays and a delay', function () {
    Queue::fake();

    Notifier::publishAsync([asyncPayload(), asyncPayload()], delaySeconds: 300);

    Queue::assertPushed(PublishNotificationJob::class, function (PublishNotificationJob $job) {
        return count($job->payloads) === 2 && $job->delay === 300;
    });
});

it('handle() runs the shared dispatch path', function () {
    $producer = new FakeKafkaProducer;
    $store = new FakeLogStore;
    $manager = new NotifierManager($producer, $store, app('config'));

    (new PublishNotificationJob([asyncPayload(), asyncPayload()]))->handle($manager);

    expect($producer->messages)->toHaveCount(2)
        ->and($producer->flushes)->toBe(1)
        ->and($store->entries)->toHaveCount(2);
});

it('the job survives serialization with payloads intact', function () {
    $payload = asyncPayload();
    $job = new PublishNotificationJob([$payload]);

    $thawed = unserialize(serialize($job));

    expect($thawed->payloads[0]->toArray())->toBe($payload->toArray());
});
