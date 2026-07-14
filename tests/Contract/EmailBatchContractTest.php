<?php

declare(strict_types=1);

use SchoolAid\Notifier\Payloads\EmailBatch\EmailBatchPayload;
use SchoolAid\Notifier\Payloads\Priority;

it('a full direct email payload validates against the vendored schema', function () {
    $wire = EmailBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->noteId(4821)
        ->email('parent@example.com')->fromName('School Office')
        ->subject('Approved')->content('<p>Approved</p>')
        ->featuredImage('https://x/img.png')->signature('Ms. R')
        ->attachment('report.pdf', 'https://signed/report.pdf')
        ->priority(Priority::Normal)
        ->build()->toArray();

    assertMatchesSchema($wire, 'email-batch.schema.json');
});

it('a minimal no-student payload without note_id validates against the patched schema', function () {
    $wire = EmailBatchPayload::builder()
        ->schoolId(42)->studentId(0)->userId(12)
        ->email('staff@example.com')
        ->subject('Password reset')->content('<p>...</p>')
        ->build()->toArray();

    expect($wire)->not->toHaveKey('note_id');
    assertMatchesSchema($wire, 'email-batch.schema.json');
});

it('pins the contract version', function () {
    expect(EmailBatchPayload::contractVersion())->toBe('1.0');
});
