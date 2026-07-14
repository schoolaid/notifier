<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Tests\Doubles;

use SchoolAid\Notifier\Contracts\KafkaProducer;

final class FakeKafkaProducer implements KafkaProducer
{
    /** @var list<array{topic: string, key: string, json: string, headers: array<string, string>}> */
    public array $messages = [];

    public int $flushes = 0;

    public bool $enabled = true;

    /** @var list<string> produce() returns false for these partition keys */
    public array $failKeys = [];

    public function produce(string $topic, string $key, string $json, array $headers): bool
    {
        $this->messages[] = ['topic' => $topic, 'key' => $key, 'json' => $json, 'headers' => $headers];

        return ! in_array($key, $this->failKeys, true);
    }

    public function flush(int $timeoutMs): int
    {
        $this->flushes++;

        return 0;
    }

    public function isEnabled(): bool
    {
        return $this->enabled;
    }

    public function metrics(): array
    {
        return ['produced' => count($this->messages), 'failed' => 0];
    }
}
