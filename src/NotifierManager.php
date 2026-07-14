<?php

declare(strict_types=1);

namespace SchoolAid\Notifier;

use DateTimeImmutable;
use Illuminate\Contracts\Bus\Dispatcher;
use Illuminate\Contracts\Config\Repository;
use Illuminate\Support\Facades\Log;
use JsonException;
use LogicException;
use SchoolAid\Notifier\Contracts\DeliveryLogStore;
use SchoolAid\Notifier\Contracts\KafkaProducer;
use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\Jobs\PublishNotificationJob;
use SchoolAid\Notifier\Logging\LogEntry;
use SchoolAid\Notifier\Results\MessageResult;
use SchoolAid\Notifier\Results\MessageStatus;
use SchoolAid\Notifier\Results\PublishResult;

final class NotifierManager
{
    public function __construct(
        private readonly KafkaProducer $producer,
        private readonly DeliveryLogStore $logStore,
        private readonly Repository $config,
    ) {}

    /** Inline (sync) produce. The audit row exists before this returns. */
    public function publish(Payload $payload): PublishResult
    {
        return $this->dispatch([$payload]);
    }

    /**
     * Inline produce of many payloads with a single flush.
     *
     * @param  list<Payload>  $payloads
     */
    public function publishBatch(array $payloads): PublishResult
    {
        return $this->dispatch($payloads);
    }

    /**
     * Queued produce via PublishNotificationJob. Outcome lands in the audit log.
     *
     * @param  Payload|list<Payload>  $payloads
     */
    public function publishAsync(Payload|array $payloads, ?int $delaySeconds = null): void
    {
        $job = new PublishNotificationJob(is_array($payloads) ? array_values($payloads) : [$payloads]);

        if ($delaySeconds !== null && $delaySeconds > 0) {
            $job->delay($delaySeconds);
        }

        app(Dispatcher::class)->dispatch($job);
    }

    public function isEnabled(): bool
    {
        return $this->producer->isEnabled();
    }

    /**
     * Shared dispatch loop: used by publish, publishBatch and PublishNotificationJob.
     *
     * @param  list<Payload>  $payloads
     */
    public function dispatch(array $payloads): PublishResult
    {
        $enabled = $this->producer->isEnabled();
        $results = [];
        $entries = [];

        foreach ($payloads as $payload) {
            $topic = $this->resolveTopic($payload->topicKey());

            try {
                $json = json_encode(
                    $payload->toArray(),
                    JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR
                );
            } catch (JsonException $e) {
                $error = 'payload could not be JSON-encoded: '.$e->getMessage();
                $results[] = new MessageResult($payload, $topic, MessageStatus::Failed, $error);
                $entries[] = new LogEntry(
                    eventId: $payload->eventId(),
                    traceId: $payload->traceId(),
                    topic: $topic,
                    partitionKey: $payload->key(),
                    payloadJson: '{}',
                    status: MessageStatus::Failed->value,
                    error: $error,
                    schoolId: $this->extractSchoolId($payload),
                    occurredAt: (new DateTimeImmutable)->format(DATE_ATOM),
                );

                continue;
            }

            if (! $enabled) {
                $status = MessageStatus::Skipped;
                $error = null;
            } else {
                $ok = $this->producer->produce($topic, $payload->key(), $json, $payload->headers());
                $status = $ok ? MessageStatus::Published : MessageStatus::Failed;
                $error = $ok ? null : 'kafka produce failed (see log channel)';
            }

            $results[] = new MessageResult($payload, $topic, $status, $error);
            $entries[] = new LogEntry(
                eventId: $payload->eventId(),
                traceId: $payload->traceId(),
                topic: $topic,
                partitionKey: $payload->key(),
                payloadJson: $json,
                status: $status->value,
                error: $error,
                schoolId: $this->extractSchoolId($payload),
                occurredAt: (new DateTimeImmutable)->format(DATE_ATOM),
            );
        }

        if ($enabled && $payloads !== []) {
            $pending = $this->producer->flush((int) $this->config->get('notifier.flush_timeout_ms', 10000));

            if ($pending > 0) {
                Log::warning("notifier: {$pending} message(s) still pending after flush timeout");
            }
        }

        $this->logStore->record($entries);

        return new PublishResult($results);
    }

    private function resolveTopic(string $topicKey): string
    {
        $topic = $this->config->get("notifier.topics.{$topicKey}");

        if (! is_string($topic) || $topic === '') {
            throw new LogicException(
                "notifier: no topic configured for key '{$topicKey}' — add it to config/notifier.php 'topics'."
            );
        }

        return $topic;
    }

    private function extractSchoolId(Payload $payload): ?int
    {
        $headers = $payload->headers();

        if (isset($headers['school-id'])) {
            return (int) $headers['school-id'];
        }

        $schoolId = $payload->toArray()['note']['school_id'] ?? null;

        return is_int($schoolId) ? $schoolId : null;
    }
}
