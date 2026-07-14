<?php

declare(strict_types=1);

it('merges the notifier config with expected defaults', function () {
    expect(config('notifier.enabled'))->toBeFalse()
        ->and(config('notifier.brokers'))->toBe('localhost:9092')
        ->and(config('notifier.topics.note_created'))->toBe('notifications.note.created')
        ->and(config('notifier.topics.note_created_priority'))->toBe('notifications.note.created.priority')
        ->and(config('notifier.topics.push_batch'))->toBe('notifications.push.batch')
        ->and(config('notifier.topics.email_batch'))->toBe('notifications.email.batch')
        ->and(config('notifier.queue.queue'))->toBe('notifications')
        ->and(config('notifier.queue.tries'))->toBe(3)
        ->and(config('notifier.logging.table'))->toBe('notification_logs')
        ->and(config('notifier.flush_timeout_ms'))->toBe(10000);
});
