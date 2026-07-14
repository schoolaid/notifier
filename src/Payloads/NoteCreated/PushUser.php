<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\NoteCreated;

final readonly class PushUser
{
    /** @param list<string> $devices FCM tokens. */
    public function __construct(
        public int $userId,
        public string $language,
        public array $devices,
    ) {}

    /** @return array{user_id: int, language: string, devices: list<string>} */
    public function toArray(): array
    {
        return ['user_id' => $this->userId, 'language' => $this->language, 'devices' => $this->devices];
    }
}
