<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Testing;

use Closure;
use PHPUnit\Framework\Assert;
use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\Results\MessageResult;
use SchoolAid\Notifier\Results\MessageStatus;
use SchoolAid\Notifier\Results\PublishResult;

final class NotifierFake
{
    /** @var list<array{payload: Payload, mode: string}> */
    private array $published = [];

    public function publish(Payload $payload): PublishResult
    {
        return $this->record([$payload], 'sync');
    }

    /** @param list<Payload> $payloads */
    public function publishBatch(array $payloads): PublishResult
    {
        return $this->record($payloads, 'sync');
    }

    /** @param Payload|list<Payload> $payloads */
    public function publishAsync(Payload|array $payloads, ?int $delaySeconds = null): void
    {
        $this->record(is_array($payloads) ? array_values($payloads) : [$payloads], 'async');
    }

    public function isEnabled(): bool
    {
        return true;
    }

    /** @return list<Payload> */
    public function published(?string $class = null): array
    {
        return array_values(array_map(
            static fn (array $r): Payload => $r['payload'],
            $this->recorded($class),
        ));
    }

    public function assertPublished(string $class, ?Closure $callback = null): void
    {
        $matching = $this->published($class);

        if ($callback !== null) {
            $matching = array_values(array_filter($matching, $callback));
        }

        Assert::assertNotEmpty(
            $matching,
            "Expected at least one published [{$class}] payload".($callback !== null ? ' matching the callback' : '').', none found.'
        );
    }

    public function assertPublishedCount(int $count, ?string $class = null): void
    {
        $actual = count($this->recorded($class));

        Assert::assertSame(
            $count,
            $actual,
            'Expected '.$count.' published payload(s)'.($class !== null ? " of [{$class}]" : '').", got {$actual}."
        );
    }

    public function assertNothingPublished(): void
    {
        Assert::assertEmpty(
            $this->published,
            'Expected no published payloads, got '.count($this->published).'.'
        );
    }

    public function assertPublishedSync(string $class): void
    {
        Assert::assertNotEmpty(
            $this->recorded($class, 'sync'),
            "Expected at least one payload of [{$class}] published via publish()/publishBatch(), none found."
        );
    }

    public function assertPublishedAsync(string $class): void
    {
        Assert::assertNotEmpty(
            $this->recorded($class, 'async'),
            "Expected at least one payload of [{$class}] published via publishAsync(), none found."
        );
    }

    /**
     * @param  list<Payload>  $payloads
     */
    private function record(array $payloads, string $mode): PublishResult
    {
        $results = [];

        foreach ($payloads as $payload) {
            $this->published[] = ['payload' => $payload, 'mode' => $mode];
            $results[] = new MessageResult($payload, 'fake', MessageStatus::Published, null);
        }

        return new PublishResult($results);
    }

    /** @return list<array{payload: Payload, mode: string}> */
    private function recorded(?string $class, ?string $mode = null): array
    {
        return array_values(array_filter(
            $this->published,
            static fn (array $r): bool => ($class === null || $r['payload'] instanceof $class)
                && ($mode === null || $r['mode'] === $mode),
        ));
    }
}
