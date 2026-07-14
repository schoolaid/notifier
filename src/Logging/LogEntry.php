<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Logging;

final readonly class LogEntry
{
    public function __construct(
        public string $eventId,
        public string $traceId,
        public string $topic,
        public string $partitionKey,
        public string $payloadJson,
        public string $status,
        public ?string $error,
        public ?int $schoolId,
        public string $occurredAt,
    ) {}
}
