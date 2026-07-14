<?php

declare(strict_types=1);

use SchoolAid\Notifier\Payloads\Priority;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;

it('a full direct push payload validates against the vendored schema', function () {
    $wire = PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->noteId(4821)
        ->title('Nuevo permiso: Bus a bus')->body('Detalle')->imageUrl('https://x/img.png')
        ->devices(['token-1'])
        ->priority(Priority::High)
        ->notificationType('student_permission_created')->itemId(789)
        ->build()->toArray();

    assertMatchesSchema($wire, 'push-batch.schema.json');
});

it('a minimal payload without note_id validates against the patched schema', function () {
    $wire = PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->title('New permission')
        ->devices(['token-1'])
        ->notificationType('student_permission_created')->itemId('789')
        ->build()->toArray();

    expect($wire)->not->toHaveKey('note_id');
    assertMatchesSchema($wire, 'push-batch.schema.json');
});

it('pins the contract version', function () {
    expect(PushBatchPayload::contractVersion())->toBe('1.0');
});
