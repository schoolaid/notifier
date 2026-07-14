<?php

declare(strict_types=1);

use PHPUnit\Framework\AssertionFailedError;
use SchoolAid\Notifier\Facades\Notifier;
use SchoolAid\Notifier\Payloads\EmailBatch\EmailBatchPayload;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;

function fakePush(int $itemId = 1): \SchoolAid\Notifier\Contracts\Payload
{
    return PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->title('t')->devices(['d'])
        ->notificationType('x')->itemId($itemId)
        ->build();
}

it('records sync and async publishes with passing results', function () {
    Notifier::fake();

    $result = Notifier::publish(fakePush());
    Notifier::publishAsync(fakePush(2));

    expect($result->allPublished())->toBeTrue()
        ->and(Notifier::published(PushBatchPayload::class))->toHaveCount(2);

    Notifier::assertPublished(PushBatchPayload::class);
    Notifier::assertPublishedCount(2);
    Notifier::assertPublishedCount(2, PushBatchPayload::class);
    Notifier::assertPublishedSync(PushBatchPayload::class);
    Notifier::assertPublishedAsync(PushBatchPayload::class);
});

it('supports payload inspection callbacks', function () {
    Notifier::fake();

    Notifier::publish(fakePush(789));

    Notifier::assertPublished(PushBatchPayload::class, function (PushBatchPayload $p) {
        return $p->toArray()['data']['item_id'] === '789';
    });
});

it('assertNothingPublished passes when quiet and fails when not', function () {
    Notifier::fake();

    Notifier::assertNothingPublished();

    Notifier::publish(fakePush());

    expect(fn () => Notifier::assertNothingPublished())->toThrow(AssertionFailedError::class);
});

it('fails assertPublished for a class that was never published', function () {
    Notifier::fake();

    Notifier::publish(fakePush());

    expect(fn () => Notifier::assertPublished(EmailBatchPayload::class))->toThrow(AssertionFailedError::class);
});

it('reports enabled and does not touch the queue', function () {
    Illuminate\Support\Facades\Queue::fake();
    Notifier::fake();

    Notifier::publishAsync(fakePush());

    expect(Notifier::isEnabled())->toBeTrue();
    Illuminate\Support\Facades\Queue::assertNothingPushed();
});
