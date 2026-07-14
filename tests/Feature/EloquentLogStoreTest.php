<?php

declare(strict_types=1);

use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Schema;
use SchoolAid\Notifier\Logging\EloquentLogStore;
use SchoolAid\Notifier\Logging\LogEntry;
use SchoolAid\Notifier\Logging\NotificationLog;

uses(RefreshDatabase::class);

function logEntry(string $eventId = 'evt-1', string $status = 'published'): LogEntry
{
    return new LogEntry(
        eventId: $eventId,
        traceId: 'req-9f8e7d6c',
        topic: 'notifications.push.batch',
        partitionKey: '456-12',
        payloadJson: '{"event_id":"evt-1"}',
        status: $status,
        error: $status === 'failed' ? 'boom' : null,
        schoolId: 42,
        occurredAt: '2026-07-13T14:30:00-06:00',
    );
}

it('creates the notification_logs table from the package migration', function () {
    expect(Schema::hasTable('notification_logs'))->toBeTrue();
});

it('records entries as append-only rows', function () {
    (new EloquentLogStore())->record([logEntry(), logEntry('evt-2', 'failed')]);

    $rows = NotificationLog::query()->orderBy('id')->get();

    expect($rows)->toHaveCount(2)
        ->and($rows[0]->event_id)->toBe('evt-1')
        ->and($rows[0]->status)->toBe('published')
        ->and($rows[0]->school_id)->toBe(42)
        ->and($rows[0]->payload)->toBe(['event_id' => 'evt-1'])
        ->and($rows[1]->status)->toBe('failed')
        ->and($rows[1]->error)->toBe('boom');
});

it('does nothing when logging is disabled', function () {
    config()->set('notifier.logging.enabled', false);

    (new EloquentLogStore())->record([logEntry()]);

    expect(NotificationLog::query()->count())->toBe(0);
});

it('never throws, even when the table is missing', function () {
    Schema::drop('notification_logs');

    (new EloquentLogStore())->record([logEntry()]);
})->throwsNoExceptions();
