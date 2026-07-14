<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Results;

final readonly class PublishResult
{
    /** @param list<MessageResult> $messages */
    public function __construct(public array $messages) {}

    /** True when no message failed or was skipped. Vacuously true for an empty dispatch. */
    public function allPublished(): bool
    {
        return $this->failed() === [] && $this->skipped() === [];
    }

    /** @return list<MessageResult> */
    public function published(): array
    {
        return $this->byStatus(MessageStatus::Published);
    }

    /** @return list<MessageResult> */
    public function failed(): array
    {
        return $this->byStatus(MessageStatus::Failed);
    }

    /** @return list<MessageResult> */
    public function skipped(): array
    {
        return $this->byStatus(MessageStatus::Skipped);
    }

    public function wasSkipped(): bool
    {
        return $this->messages !== [] && count($this->skipped()) === count($this->messages);
    }

    /** @return list<MessageResult> */
    private function byStatus(MessageStatus $status): array
    {
        return array_values(array_filter(
            $this->messages,
            static fn (MessageResult $m): bool => $m->status === $status,
        ));
    }
}
