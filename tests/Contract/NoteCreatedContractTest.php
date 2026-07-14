<?php

declare(strict_types=1);

use SchoolAid\Notifier\Payloads\NoteCreated\NoteCreatedPayload;

it('every vendored canonical example validates against the vendored schema', function (string $file) {
    $example = json_decode(
        (string) file_get_contents(__DIR__.'/../../resources/schemas/examples/note-created/'.$file),
        associative: true
    );

    assertMatchesSchema($example, 'note-created.schema.json');
})->with(['push-and-email.json', 'push-only.json', 'email-only.json']);

it('a note payload with both channels validates against the vendored schema', function () {
    $wire = NoteCreatedPayload::builder()
        ->note(noteId: 4821, schoolId: 12, title: 'Assignment Due Tomorrow', fromName: 'Ms. Rodriguez',
            content: '<p>Reminder</p>', important: true, signature: 'Ms. Rodriguez — 5th Grade')
        ->pushText(title: ['es' => 'Tarea', 'en' => 'Assignment'], body: ['es' => 'Recordatorio'])
        ->channels(['push', 'email'])
        ->recipient(studentId: 7391)
        ->pushUser(userId: 501, language: 'es', devices: ['fcm-token-abc123'])
        ->emailUser(userId: 501, email: 'parent@example.com')
        ->metadata(userId: 501)
        ->build()->toArray();

    assertMatchesSchema($wire, 'note-created.schema.json');
});

it('reproduces the canonical push-and-email example field by field', function () {
    $example = json_decode(
        (string) file_get_contents(__DIR__.'/../../resources/schemas/examples/note-created/push-and-email.json'),
        associative: true
    );

    $payload = NoteCreatedPayload::builder()
        ->eventId($example['event_id'])
        ->timestamp($example['timestamp'])
        ->traceId($example['metadata']['trace_id'])
        ->note(
            noteId: $example['note']['note_id'],
            schoolId: $example['note']['school_id'],
            title: $example['note']['title'],
            fromName: $example['note']['from_name'],
            content: $example['note']['content'],
            subject: $example['note']['subject'],
            important: $example['note']['important'],
            signature: $example['note']['signature'],
        )
        ->pushText(title: $example['note']['push_title'], body: $example['note']['push_body'])
        ->channels($example['note']['channels'])
        ->recipient(studentId: $example['recipient']['student_id'])
        ->pushUser(
            userId: $example['recipient']['users'][0]['user_id'],
            language: $example['recipient']['users'][0]['language'],
            devices: $example['recipient']['users'][0]['devices'],
        )
        ->emailUser(
            userId: $example['recipient']['email_users'][0]['user_id'],
            email: $example['recipient']['email_users'][0]['email'],
        )
        ->metadata(userId: $example['metadata']['user_id'], createdAt: $example['metadata']['created_at'])
        ->build();

    expect(normalizeNulls($payload->toArray()))->toEqual(normalizeNulls($example))
        ->and($payload->topicKey())->toBe('note_created_priority');   // example note is important
    assertMatchesSchema($payload->toArray(), 'note-created.schema.json');
});
