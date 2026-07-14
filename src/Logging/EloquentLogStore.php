<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Logging;

use Illuminate\Support\Carbon;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;
use SchoolAid\Notifier\Contracts\DeliveryLogStore;
use Throwable;

final class EloquentLogStore implements DeliveryLogStore
{
    public function record(array $entries): void
    {
        if ($entries === [] || config('notifier.logging.enabled', true) !== true) {
            return;
        }

        try {
            $now = Carbon::now();

            $rows = array_map(static fn (LogEntry $e): array => [
                'event_id' => $e->eventId,
                'trace_id' => $e->traceId,
                'topic' => $e->topic,
                'partition_key' => $e->partitionKey,
                'payload' => $e->payloadJson,
                'status' => $e->status,
                'error' => $e->error,
                'school_id' => $e->schoolId,
                'occurred_at' => Carbon::parse($e->occurredAt)->toDateTimeString(),
                'created_at' => $now,
            ], $entries);

            $table = (string) config('notifier.logging.table', 'notification_logs');
            $chunkSize = max(1, (int) config('notifier.logging.chunk', 500));

            foreach (array_chunk($rows, $chunkSize) as $chunk) {
                DB::table($table)->insert($chunk);
            }
        } catch (Throwable $e) {
            Log::warning('notifier: failed to record delivery log', [
                'error' => $e->getMessage(),
                'entries' => count($entries),
            ]);
        }
    }
}
