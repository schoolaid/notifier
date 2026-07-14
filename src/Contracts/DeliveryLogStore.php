<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Contracts;

use SchoolAid\Notifier\Logging\LogEntry;

interface DeliveryLogStore
{
    /**
     * Persist one row per entry. Implementations MUST NOT throw —
     * a logging failure must never turn a successful produce into an error.
     *
     * @param  list<LogEntry>  $entries
     */
    public function record(array $entries): void;
}
