<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Results;

use SchoolAid\Notifier\Contracts\Payload;

final readonly class MessageResult
{
    public function __construct(
        public Payload $payload,
        public string $topic,
        public MessageStatus $status,
        public ?string $error = null,
    ) {}
}
