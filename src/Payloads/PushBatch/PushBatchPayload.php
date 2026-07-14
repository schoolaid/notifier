<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\PushBatch;

use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\Payloads\Priority;

final readonly class PushBatchPayload implements Payload
{
    /**
     * @internal Use PushBatchPayload::builder().
     *
     * @param  list<string>  $devices
     * @param  array<string, string>  $data
     */
    public function __construct(
        public string $eventId,
        public string $traceId,
        public ?int $noteId,
        public int $schoolId,
        public int $studentId,
        public int $userId,
        public string $title,
        public ?string $body,
        public ?string $imageUrl,
        public Priority $priority,
        public array $devices,
        public array $data,
    ) {}

    public static function builder(): PushBatchBuilder
    {
        return new PushBatchBuilder;
    }

    public function topicKey(): string
    {
        return 'push_batch';
    }

    public function key(): string
    {
        return "{$this->studentId}-{$this->userId}";
    }

    public function headers(): array
    {
        return [
            'trace-id' => $this->traceId,
            'school-id' => (string) $this->schoolId,
            'priority' => $this->priority->value,
        ];
    }

    public function toArray(): array
    {
        $wire = [
            'event_id' => $this->eventId,
            'trace_id' => $this->traceId,
            'school_id' => $this->schoolId,
            'student_id' => $this->studentId,
            'user_id' => $this->userId,
            'title' => $this->title,
            'priority' => $this->priority->value,
            'devices' => $this->devices,
            'data' => $this->data,
        ];

        if ($this->noteId !== null) {
            $wire['note_id'] = $this->noteId;
        }

        if ($this->body !== null) {
            $wire['body'] = $this->body;
        }

        if ($this->imageUrl !== null) {
            $wire['image_url'] = $this->imageUrl;
        }

        return $wire;
    }

    public static function contractVersion(): string
    {
        return '1.0';
    }

    public function eventId(): string
    {
        return $this->eventId;
    }

    public function traceId(): string
    {
        return $this->traceId;
    }
}
