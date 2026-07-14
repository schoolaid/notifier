<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\NoteCreated;

use DateTimeImmutable;
use Illuminate\Support\Str;
use SchoolAid\Notifier\Exceptions\InvalidPayloadException;

final class NoteCreatedBuilder
{
    private ?string $eventId = null;

    private ?string $timestamp = null;

    private ?string $traceId = null;

    private ?int $noteId = null;

    private ?int $schoolId = null;

    private ?string $title = null;

    private ?string $subject = null;

    private ?string $fromName = null;

    /** @var array<string, string>|null */
    private ?array $pushTitle = null;

    /** @var array<string, string>|null */
    private ?array $pushBody = null;

    private ?string $content = null;

    private bool $important = false;

    private ?string $featuredImage = null;

    private ?string $signature = null;

    /** @var list<string> */
    private array $channels = [];

    private ?int $studentId = null;

    /** @var list<PushUser> */
    private array $users = [];

    /** @var list<EmailUser> */
    private array $emailUsers = [];

    /** @var list<Attachment> */
    private array $attachments = [];

    private ?int $metadataUserId = null;

    private ?string $createdAt = null;

    private ?string $scheduledAt = null;

    private ?bool $onPriorityTopic = null;

    public function note(
        int $noteId,
        int $schoolId,
        string $title,
        string $fromName,
        string $content,
        ?string $subject = null,
        bool $important = false,
        ?string $featuredImage = null,
        ?string $signature = null,
    ): self {
        $this->noteId = $noteId;
        $this->schoolId = $schoolId;
        $this->title = $title;
        $this->fromName = $fromName;
        $this->content = $content;
        $this->subject = $subject;
        $this->important = $important;
        $this->featuredImage = $featuredImage;
        $this->signature = $signature;

        return $this;
    }

    /**
     * @param  array<string, string>|null  $title
     * @param  array<string, string>|null  $body
     */
    public function pushText(?array $title = null, ?array $body = null): self
    {
        $this->pushTitle = $title;
        $this->pushBody = $body;

        return $this;
    }

    /** @param list<string> $channels Subset of ['push', 'email']. */
    public function channels(array $channels): self
    {
        $this->channels = array_values($channels);

        return $this;
    }

    public function recipient(int $studentId): self
    {
        $this->studentId = $studentId;

        return $this;
    }

    /** @param list<string> $devices FCM tokens. */
    public function pushUser(int $userId, string $language, array $devices): self
    {
        $this->users[] = new PushUser($userId, $language, array_values($devices));

        return $this;
    }

    public function emailUser(int $userId, string $email): self
    {
        $this->emailUsers[] = new EmailUser($userId, $email);

        return $this;
    }

    public function attachment(string $filename, string $path, string $url): self
    {
        $this->attachments[] = new Attachment($filename, $path, $url);

        return $this;
    }

    public function metadata(int $userId, ?string $scheduledAt = null, ?string $createdAt = null): self
    {
        $this->metadataUserId = $userId;
        $this->scheduledAt = $scheduledAt;
        $this->createdAt = $createdAt;

        return $this;
    }

    public function traceId(string $traceId): self
    {
        $this->traceId = $traceId;

        return $this;
    }

    public function eventId(string $eventId): self
    {
        $this->eventId = $eventId;

        return $this;
    }

    public function timestamp(string $timestamp): self
    {
        $this->timestamp = $timestamp;

        return $this;
    }

    public function onPriorityTopic(bool $onPriorityTopic): self
    {
        $this->onPriorityTopic = $onPriorityTopic;

        return $this;
    }

    public function build(): NoteCreatedPayload
    {
        $errors = [];

        if ($this->noteId === null) {
            $errors[] = 'note(...) is required';
        }

        if ($this->studentId === null) {
            $errors[] = 'recipient(...) is required';
        }

        if ($this->metadataUserId === null) {
            $errors[] = 'metadata(...) is required';
        }

        if ($this->title !== null && trim($this->title) === '') {
            $errors[] = 'note.title must be non-empty';
        }

        if ($this->fromName !== null && trim($this->fromName) === '') {
            $errors[] = 'note.from_name must be non-empty';
        }

        if ($this->content !== null && trim($this->content) === '') {
            $errors[] = 'note.content must be non-empty';
        }

        if ($this->channels === []) {
            $errors[] = 'channels is required and must be a non-empty subset of ["push","email"]';
        } else {
            $invalid = array_diff($this->channels, ['push', 'email']);

            if ($invalid !== []) {
                $errors[] = 'channels contains invalid entries: '.implode(',', $invalid);
            }

            if (count($this->channels) !== count(array_unique($this->channels))) {
                $errors[] = 'channels contains duplicates';
            }
        }

        if (in_array('push', $this->channels, true)) {
            if ($this->users === []) {
                $errors[] = 'channel "push" requires at least one pushUser(...)';
            }

            foreach ($this->users as $i => $user) {
                if ($user->devices === []) {
                    $errors[] = "recipient.users[{$i}] must have at least one device token";
                }
            }
        }

        if (in_array('email', $this->channels, true) && $this->emailUsers === []) {
            $errors[] = 'channel "email" requires at least one emailUser(...)';
        }

        foreach ($this->emailUsers as $i => $user) {
            if (filter_var($user->email, FILTER_VALIDATE_EMAIL) === false) {
                $errors[] = "recipient.email_users[{$i}].email is not a valid email address";
            }
        }

        foreach ([['push_title', $this->pushTitle], ['push_body', $this->pushBody]] as [$name, $map]) {
            if ($map === null) {
                continue;
            }

            foreach ($map as $lang => $text) {
                if (! is_string($lang) || ! is_string($text)) {
                    $errors[] = "note.{$name} must be a map of language code => string";

                    break;
                }
            }
        }

        foreach ($this->attachments as $i => $attachment) {
            if ($attachment->filename === '' || $attachment->path === '' || $attachment->url === '') {
                $errors[] = "attachments[{$i}] must have non-empty filename, path and url";
            }
        }

        if ($errors !== []) {
            throw new InvalidPayloadException($errors);
        }

        $now = (new DateTimeImmutable)->format(DATE_ATOM);

        return new NoteCreatedPayload(
            eventId: $this->eventId ?? Str::uuid()->toString(),
            timestamp: $this->timestamp ?? $now,
            noteId: $this->noteId,
            schoolId: $this->schoolId,
            title: $this->title,
            subject: ($this->subject === null || trim($this->subject) === '') ? $this->title : $this->subject,
            fromName: $this->fromName,
            pushTitle: $this->pushTitle,
            pushBody: $this->pushBody,
            content: $this->content,
            important: $this->important,
            featuredImage: $this->featuredImage,
            signature: $this->signature,
            channels: $this->channels,
            studentId: $this->studentId,
            users: $this->users,
            emailUsers: $this->emailUsers,
            attachments: $this->attachments,
            traceId: $this->traceId ?? Str::uuid()->toString(),
            metadataUserId: $this->metadataUserId,
            createdAt: $this->createdAt ?? $now,
            scheduledAt: $this->scheduledAt,
            onPriorityTopic: $this->onPriorityTopic ?? $this->important,
        );
    }
}
