<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Kafka;

use SchoolAid\Notifier\Contracts\KafkaProducer;

final class NullProducer implements KafkaProducer
{
    public function produce(string $topic, string $key, string $json, array $headers): bool
    {
        return false;
    }

    public function flush(int $timeoutMs): int
    {
        return 0;
    }

    public function isEnabled(): bool
    {
        return false;
    }

    public function metrics(): array
    {
        return ['produced' => 0, 'failed' => 0];
    }
}
