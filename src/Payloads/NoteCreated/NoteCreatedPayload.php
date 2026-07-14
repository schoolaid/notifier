<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\NoteCreated;

use SchoolAid\Notifier\Contracts\Payload;

final readonly class NoteCreatedPayload implements Payload
{
    /**
     * @internal Use NoteCreatedPayload::builder().
     *
     * @param  array<string, string>|null  $pushTitle
     * @param  array<string, string>|null  $pushBody
     * @param  list<string>  $channels
     * @param  list<PushUser>  $users
     * @param  list<EmailUser>  $emailUsers
     * @param  list<Attachment>  $attachments
     */
    public function __construct(
        public string $eventId,
        public string $timestamp,
        public int $noteId,
        public int $schoolId,
        public string $title,
        public string $subject,
        public string $fromName,
        public ?array $pushTitle,
        public ?array $pushBody,
        public string $content,
        public bool $important,
        public ?string $featuredImage,
        public ?string $signature,
        public array $channels,
        public int $studentId,
        public array $users,
        public array $emailUsers,
        public array $attachments,
        public string $traceId,
        public int $metadataUserId,
        public string $createdAt,
        public ?string $scheduledAt,
        public bool $onPriorityTopic,
    ) {}

    public static function builder(): NoteCreatedBuilder
    {
        return new NoteCreatedBuilder;
    }

    public function topicKey(): string
    {
        return $this->onPriorityTopic ? 'note_created_priority' : 'note_created';
    }

    public function key(): string
    {
        return (string) $this->studentId;
    }

    public function headers(): array
    {
        return ['trace-id' => $this->traceId];
    }

    public function toArray(): array
    {
        $note = [
            'note_id' => $this->noteId,
            'school_id' => $this->schoolId,
            'title' => $this->title,
            'subject' => $this->subject,
            'from_name' => $this->fromName,
            'content' => $this->content,
            'important' => $this->important,
            'channels' => $this->channels,
        ];

        if ($this->pushTitle !== null) {
            $note['push_title'] = $this->pushTitle;
        }

        if ($this->pushBody !== null) {
            $note['push_body'] = $this->pushBody;
        }

        if ($this->featuredImage !== null) {
            $note['featured_image'] = $this->featuredImage;
        }

        if ($this->signature !== null) {
            $note['signature'] = $this->signature;
        }

        return [
            'version' => self::contractVersion(),
            'event_type' => 'note.created',
            'event_id' => $this->eventId,
            'timestamp' => $this->timestamp,
            'note' => $note,
            'recipient' => [
                'student_id' => $this->studentId,
                'users' => array_map(static fn (PushUser $u): array => $u->toArray(), $this->users),
                'email_users' => array_map(static fn (EmailUser $u): array => $u->toArray(), $this->emailUsers),
            ],
            'attachments' => array_map(static fn (Attachment $a): array => $a->toArray(), $this->attachments),
            'metadata' => [
                'trace_id' => $this->traceId,
                'user_id' => $this->metadataUserId,
                'created_at' => $this->createdAt,
                'scheduled_at' => $this->scheduledAt,
            ],
        ];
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
