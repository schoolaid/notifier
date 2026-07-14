<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Tests\Doubles;

use SchoolAid\Notifier\Contracts\DeliveryLogStore;
use SchoolAid\Notifier\Logging\LogEntry;

final class FakeLogStore implements DeliveryLogStore
{
    /** @var list<LogEntry> */
    public array $entries = [];

    public function record(array $entries): void
    {
        $this->entries = [...$this->entries, ...$entries];
    }
}
