<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Jobs;

use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\SerializesModels;
use Illuminate\Support\Facades\Log;
use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\NotifierManager;
use Throwable;

final class PublishNotificationJob implements ShouldQueue
{
    use Dispatchable;
    use InteractsWithQueue;
    use Queueable;
    use SerializesModels;

    public int $tries;

    /** @var list<int> */
    public array $backoff;

    /** @param list<Payload> $payloads */
    public function __construct(public array $payloads)
    {
        $this->tries = (int) config('notifier.queue.tries', 3);
        $this->backoff = array_values((array) config('notifier.queue.backoff', [10, 60, 300]));
        $this->onQueue((string) config('notifier.queue.queue', 'notifications'));

        $connection = config('notifier.queue.connection');

        if (is_string($connection) && $connection !== '') {
            $this->onConnection($connection);
        }
    }

    public function handle(NotifierManager $manager): void
    {
        $manager->dispatch($this->payloads);
    }

    public function failed(Throwable $e): void
    {
        Log::error('notifier: publish job failed permanently', [
            'error' => $e->getMessage(),
            'payloads' => count($this->payloads),
        ]);
    }
}
