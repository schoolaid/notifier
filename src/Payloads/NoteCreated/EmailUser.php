<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\NoteCreated;

final readonly class EmailUser
{
    public function __construct(
        public int $userId,
        public string $email,
    ) {}

    /** @return array{user_id: int, email: string} */
    public function toArray(): array
    {
        return ['user_id' => $this->userId, 'email' => $this->email];
    }
}
