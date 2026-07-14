<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Contracts;

interface Payload
{
    /** Logical topic key resolved via config('notifier.topics.<key>'), e.g. 'note_created_priority'. */
    public function topicKey(): string;

    /** Kafka partition key. */
    public function key(): string;

    /** @return array<string, string> Kafka headers. Empty array allowed. */
    public function headers(): array;

    /** @return array<string, mixed> Exact wire shape (snake_case keys). */
    public function toArray(): array;

    /** Contract version this class implements, e.g. '1.0'. */
    public static function contractVersion(): string;

    public function eventId(): string;

    public function traceId(): string;
}
