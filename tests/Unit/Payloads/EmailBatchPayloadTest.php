<?php

declare(strict_types=1);

use SchoolAid\Notifier\Exceptions\InvalidPayloadException;
use SchoolAid\Notifier\Payloads\EmailBatch\EmailBatchBuilder;
use SchoolAid\Notifier\Payloads\EmailBatch\EmailBatchPayload;
use SchoolAid\Notifier\Payloads\Priority;

function validEmailBuilder(): EmailBatchBuilder
{
    return EmailBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->email('parent@example.com')
        ->subject('Permission approved')
        ->content('<p>Approved</p>');
}

it('builds a valid payload with auto identifiers and normal priority', function () {
    $p = validEmailBuilder()->build();
    $wire = $p->toArray();

    expect($p->eventId())->toBeUuid()
        ->and($p->traceId())->toBeUuid()
        ->and($wire['email'])->toBe('parent@example.com')
        ->and($wire['subject'])->toBe('Permission approved')
        ->and($wire['content'])->toBe('<p>Approved</p>')
        ->and($wire['priority'])->toBe('normal');
});

it('exposes topic key, email-suffixed partition key and derived headers', function () {
    $p = validEmailBuilder()->traceId('trace-y')->priority(Priority::High)->build();

    expect($p->topicKey())->toBe('email_batch')
        ->and($p->key())->toBe('456-12-email')
        ->and($p->headers())->toBe([
            'trace-id' => 'trace-y',
            'school-id' => '42',
            'priority' => 'high',
        ]);
});

it('omits optional fields from the wire format when not set', function () {
    $wire = validEmailBuilder()->build()->toArray();

    expect($wire)->not->toHaveKeys(['note_id', 'from_name', 'featured_image', 'signature', 'attachments']);
});

it('includes optional fields and attachments when set', function () {
    $wire = validEmailBuilder()
        ->noteId(4821)->fromName('School Office')->featuredImage('https://x/img.png')->signature('Ms. R')
        ->attachment('report.pdf', 'https://signed/report.pdf')
        ->build()->toArray();

    expect($wire['note_id'])->toBe(4821)
        ->and($wire['from_name'])->toBe('School Office')
        ->and($wire['attachments'])->toBe([['filename' => 'report.pdf', 'url' => 'https://signed/report.pdf']]);
});

it('supports the studentId 0 = no-student convention', function () {
    $p = validEmailBuilder()->studentId(0)->build();

    expect($p->key())->toBe('0-12-email')
        ->and($p->toArray()['student_id'])->toBe(0);
});

it('accumulates all validation errors at once', function () {
    try {
        EmailBatchPayload::builder()->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('schoolId is required')
            ->toContain('studentId is required')
            ->toContain('userId is required')
            ->toContain('email is required and must be a valid email address')
            ->toContain('subject is required and must be non-empty')
            ->toContain('content is required and must be non-empty');
    }
});

it('rejects invalid email addresses and empty attachment parts', function () {
    try {
        validEmailBuilder()->email('not-an-email')->attachment('', '')->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('email is required and must be a valid email address')
            ->toContain('attachments[0] must have non-empty filename and url');
    }
});

it('survives a serialize/unserialize round trip', function () {
    $p = validEmailBuilder()->attachment('a.pdf', 'https://signed/a.pdf')->build();

    expect(unserialize(serialize($p))->toArray())->toBe($p->toArray());
});
