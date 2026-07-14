<?php

declare(strict_types=1);

use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;
use SchoolAid\Notifier\Results\MessageResult;
use SchoolAid\Notifier\Results\MessageStatus;
use SchoolAid\Notifier\Results\PublishResult;

function pushResult(MessageStatus $status): MessageResult
{
    $payload = PushBatchPayload::builder()
        ->schoolId(1)->studentId(2)->userId(3)->title('t')->devices(['d'])
        ->notificationType('x')->itemId(1)->build();

    return new MessageResult($payload, 'notifications.push.batch', $status,
        $status === MessageStatus::Failed ? 'boom' : null);
}

it('partitions messages by status preserving order', function () {
    $r = new PublishResult([
        pushResult(MessageStatus::Published),
        pushResult(MessageStatus::Failed),
        pushResult(MessageStatus::Published),
    ]);

    expect($r->published())->toHaveCount(2)
        ->and($r->failed())->toHaveCount(1)
        ->and($r->skipped())->toHaveCount(0)
        ->and($r->failed()[0]->error)->toBe('boom')
        ->and($r->allPublished())->toBeFalse()
        ->and($r->wasSkipped())->toBeFalse();
});

it('reports allPublished when every message succeeded', function () {
    $r = new PublishResult([pushResult(MessageStatus::Published)]);

    expect($r->allPublished())->toBeTrue();
});

it('reports wasSkipped only when every message was skipped', function () {
    $allSkipped = new PublishResult([pushResult(MessageStatus::Skipped), pushResult(MessageStatus::Skipped)]);
    $mixed = new PublishResult([pushResult(MessageStatus::Skipped), pushResult(MessageStatus::Published)]);
    $empty = new PublishResult([]);

    expect($allSkipped->wasSkipped())->toBeTrue()
        ->and($mixed->wasSkipped())->toBeFalse()
        ->and($empty->wasSkipped())->toBeFalse();
});

it('allPublished is vacuously true and wasSkipped false for an empty result', function () {
    $r = new PublishResult([]);

    expect($r->allPublished())->toBeTrue()
        ->and($r->wasSkipped())->toBeFalse();
});
