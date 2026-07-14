<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\EmailBatch;

use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\Payloads\Priority;

final readonly class EmailBatchPayload implements Payload
{
    /**
     * @internal Use EmailBatchPayload::builder().
     *
     * @param  list<array{filename: string, url: string}>  $attachments
     */
    public function __construct(
        public string $eventId,
        public string $traceId,
        public ?int $noteId,
        public int $schoolId,
        public int $studentId,
        public int $userId,
        public string $email,
        public ?string $fromName,
        public string $subject,
        public string $content,
        public ?string $featuredImage,
        public ?string $signature,
        public array $attachments,
        public Priority $priority,
    ) {}

    public static function builder(): EmailBatchBuilder
    {
        return new EmailBatchBuilder;
    }

    public function topicKey(): string
    {
        return 'email_batch';
    }

    public function key(): string
    {
        return "{$this->studentId}-{$this->userId}-email";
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
            'email' => $this->email,
            'subject' => $this->subject,
            'content' => $this->content,
            'priority' => $this->priority->value,
        ];

        if ($this->noteId !== null) {
            $wire['note_id'] = $this->noteId;
        }

        if ($this->fromName !== null) {
            $wire['from_name'] = $this->fromName;
        }

        if ($this->featuredImage !== null) {
            $wire['featured_image'] = $this->featuredImage;
        }

        if ($this->signature !== null) {
            $wire['signature'] = $this->signature;
        }

        if ($this->attachments !== []) {
            $wire['attachments'] = $this->attachments;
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
