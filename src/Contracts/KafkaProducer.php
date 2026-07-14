<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Contracts;

interface KafkaProducer
{
    /**
     * Produce one message. True on enqueue success, false on failure.
     * MUST NOT throw for broker/enqueue errors; MAY throw MissingRdKafkaException
     * on first call if the extension is absent while the producer is enabled.
     *
     * @param  array<string, string>  $headers
     */
    public function produce(string $topic, string $key, string $json, array $headers): bool;

    /** Wait up to $timeoutMs for outstanding messages. Returns how many are still pending. */
    public function flush(int $timeoutMs): int;

    public function isEnabled(): bool;

    /** @return array{produced: int, failed: int} Counters since this instance was created. */
    public function metrics(): array;
}
