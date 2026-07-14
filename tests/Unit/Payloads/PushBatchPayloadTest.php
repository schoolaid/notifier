<?php

declare(strict_types=1);

use SchoolAid\Notifier\Exceptions\InvalidPayloadException;
use SchoolAid\Notifier\Payloads\Priority;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchBuilder;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;

function validPushBuilder(): PushBatchBuilder
{
    return PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->title('Nuevo permiso: Bus a bus')
        ->devices(['token-1', 'token-2'])
        ->notificationType('student_permission_created')
        ->itemId(789);
}

it('builds a valid payload with auto-generated identifiers and defaults', function () {
    $p = validPushBuilder()->build();
    $wire = $p->toArray();

    expect($p->eventId())->toBeUuid()
        ->and($p->traceId())->toBeUuid()
        ->and($wire['priority'])->toBe('normal')
        ->and($wire['devices'])->toBe(['token-1', 'token-2'])
        ->and($wire['data'])->toBe([
            'notification_type' => 'student_permission_created',
            'item_id' => '789',
            'student_id' => '456',
        ]);
});

it('exposes topic key, fan-out-format partition key and derived headers', function () {
    $p = validPushBuilder()->traceId('trace-x')->priority(Priority::High)->build();

    expect($p->topicKey())->toBe('push_batch')
        ->and($p->key())->toBe('456-12')
        ->and($p->headers())->toBe([
            'trace-id' => 'trace-x',
            'school-id' => '42',
            'priority' => 'high',
        ]);
});

it('omits note_id, body and image_url from the wire format when not set', function () {
    $wire = validPushBuilder()->build()->toArray();

    expect($wire)->not->toHaveKeys(['note_id', 'body', 'image_url']);
});

it('includes note_id, body and image_url when set', function () {
    $wire = validPushBuilder()->noteId(4821)->body('cuerpo')->imageUrl('https://x/img.png')->build()->toArray();

    expect($wire['note_id'])->toBe(4821)
        ->and($wire['body'])->toBe('cuerpo')
        ->and($wire['image_url'])->toBe('https://x/img.png');
});

it('casts scalar extra data values to strings', function () {
    $wire = validPushBuilder()->data(['count' => 3, 'flag' => true, 'note' => 'x'])->build()->toArray();

    expect($wire['data']['count'])->toBe('3')
        ->and($wire['data']['flag'])->toBe('true')
        ->and($wire['data']['note'])->toBe('x');
});

it('reserved data keys win over caller-supplied duplicates', function () {
    $wire = validPushBuilder()->data(['student_id' => '999'])->build()->toArray();

    expect($wire['data']['student_id'])->toBe('456');
});

it('accumulates all validation errors at once', function () {
    try {
        PushBatchPayload::builder()->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('schoolId is required')
            ->toContain('studentId is required')
            ->toContain('userId is required')
            ->toContain('title is required and must be non-empty')
            ->toContain('devices must be a non-empty list of FCM tokens')
            ->toContain('notificationType is required and must be non-empty')
            ->toContain('itemId is required and must be non-empty');
    }
});

it('rejects empty device tokens and non-scalar data values', function () {
    try {
        validPushBuilder()->devices(['ok', ''])->data(['bad' => ['array']])->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('devices[1] must be a non-empty string')
            ->toContain('data.bad must be a scalar (FCM requires string values)');
    }
});

it('survives a serialize/unserialize round trip (queued path)', function () {
    $p = validPushBuilder()->build();

    expect(unserialize(serialize($p))->toArray())->toBe($p->toArray());
});
