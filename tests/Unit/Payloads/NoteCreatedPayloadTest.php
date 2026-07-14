<?php

declare(strict_types=1);

use SchoolAid\Notifier\Exceptions\InvalidPayloadException;
use SchoolAid\Notifier\Payloads\NoteCreated\NoteCreatedBuilder;
use SchoolAid\Notifier\Payloads\NoteCreated\NoteCreatedPayload;

function validNoteBuilder(): NoteCreatedBuilder
{
    return NoteCreatedPayload::builder()
        ->note(noteId: 4821, schoolId: 12, title: 'Field trip', fromName: 'Ms. Rodriguez', content: '<p>Details</p>')
        ->channels(['push', 'email'])
        ->recipient(studentId: 7391)
        ->pushUser(userId: 501, language: 'es', devices: ['fcm-1'])
        ->emailUser(userId: 501, email: 'parent@example.com')
        ->metadata(userId: 501);
}

it('builds a valid payload with auto identifiers, timestamps and envelope constants', function () {
    $wire = validNoteBuilder()->build()->toArray();

    expect($wire['version'])->toBe('1.0')
        ->and($wire['event_type'])->toBe('note.created')
        ->and($wire['event_id'])->toBeUuid()
        ->and($wire['timestamp'])->not->toBeEmpty()
        ->and($wire['note']['subject'])->toBe('Field trip')     // falls back to title
        ->and($wire['note']['important'])->toBeFalse()
        ->and($wire['recipient']['student_id'])->toBe(7391)
        ->and($wire['recipient']['users'])->toBe([['user_id' => 501, 'language' => 'es', 'devices' => ['fcm-1']]])
        ->and($wire['recipient']['email_users'])->toBe([['user_id' => 501, 'email' => 'parent@example.com']])
        ->and($wire['attachments'])->toBe([])
        ->and($wire['metadata']['user_id'])->toBe(501)
        ->and($wire['metadata']['scheduled_at'])->toBeNull();
});

it('routes to the normal topic by default and the priority topic when important', function () {
    expect(validNoteBuilder()->build()->topicKey())->toBe('note_created');

    $important = NoteCreatedPayload::builder()
        ->note(noteId: 1, schoolId: 12, title: 'T', fromName: 'F', content: 'C', important: true)
        ->channels(['push'])->recipient(studentId: 7391)
        ->pushUser(userId: 501, language: 'es', devices: ['fcm-1'])
        ->metadata(userId: 501)->build();

    expect($important->topicKey())->toBe('note_created_priority')
        ->and($important->toArray()['note']['important'])->toBeTrue();
});

it('lets onPriorityTopic override the important-based routing', function () {
    $p = NoteCreatedPayload::builder()
        ->note(noteId: 1, schoolId: 12, title: 'T', fromName: 'F', content: 'C', important: true)
        ->channels(['push'])->recipient(studentId: 7391)
        ->pushUser(userId: 501, language: 'es', devices: ['fcm-1'])
        ->metadata(userId: 501)
        ->onPriorityTopic(false)->build();

    expect($p->topicKey())->toBe('note_created')
        ->and($p->toArray()['note']['important'])->toBeTrue();
});

it('uses the student id as partition key and sets only the trace-id header', function () {
    $p = validNoteBuilder()->traceId('req-9f8e7d6c')->build();

    expect($p->key())->toBe('7391')
        ->and($p->headers())->toBe(['trace-id' => 'req-9f8e7d6c']);
});

it('includes push_title/push_body maps only when provided', function () {
    $without = validNoteBuilder()->build()->toArray();
    $with = validNoteBuilder()
        ->pushText(title: ['es' => 'Hola', 'en' => 'Hi'], body: ['es' => 'Cuerpo'])
        ->build()->toArray();

    expect($without['note'])->not->toHaveKeys(['push_title', 'push_body'])
        ->and($with['note']['push_title'])->toBe(['es' => 'Hola', 'en' => 'Hi'])
        ->and($with['note']['push_body'])->toBe(['es' => 'Cuerpo']);
});

it('requires push recipients with devices when the push channel is on', function () {
    try {
        NoteCreatedPayload::builder()
            ->note(noteId: 1, schoolId: 12, title: 'T', fromName: 'F', content: 'C')
            ->channels(['push'])->recipient(studentId: 7391)
            ->metadata(userId: 501)->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('channel "push" requires at least one pushUser(...)');
    }
});

it('requires email recipients when the email channel is on', function () {
    try {
        NoteCreatedPayload::builder()
            ->note(noteId: 1, schoolId: 12, title: 'T', fromName: 'F', content: 'C')
            ->channels(['email'])->recipient(studentId: 7391)
            ->metadata(userId: 501)->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('channel "email" requires at least one emailUser(...)');
    }
});

it('rejects invalid channels, duplicate channels and empty channel list', function () {
    try {
        validNoteBuilder()->channels([])->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('channels is required and must be a non-empty subset of ["push","email"]');
    }

    try {
        validNoteBuilder()->channels(['push', 'sms'])->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('channels contains invalid entries: sms');
    }

    try {
        validNoteBuilder()->channels(['push', 'push'])->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('channels contains duplicates');
    }
});

it('accumulates missing-section errors at once', function () {
    try {
        NoteCreatedPayload::builder()->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('note(...) is required')
            ->toContain('recipient(...) is required')
            ->toContain('metadata(...) is required')
            ->toContain('channels is required and must be a non-empty subset of ["push","email"]');
    }
});

it('rejects invalid email addresses and incomplete attachments', function () {
    try {
        validNoteBuilder()
            ->emailUser(userId: 502, email: 'nope')
            ->attachment(filename: 'a.pdf', path: '', url: 'https://x/a.pdf')
            ->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('recipient.email_users[1].email is not a valid email address')
            ->toContain('attachments[0] must have non-empty filename, path and url');
    }
});

it('survives a serialize/unserialize round trip', function () {
    $p = validNoteBuilder()->attachment(filename: 'a.pdf', path: 'notes/a.pdf', url: 'https://signed/a.pdf')->build();

    expect(unserialize(serialize($p))->toArray())->toBe($p->toArray());
});
