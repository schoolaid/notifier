<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\EmailBatch;

use Illuminate\Support\Str;
use SchoolAid\Notifier\Exceptions\InvalidPayloadException;
use SchoolAid\Notifier\Payloads\Priority;

final class EmailBatchBuilder
{
    private ?string $eventId = null;

    private ?string $traceId = null;

    private ?int $noteId = null;

    private ?int $schoolId = null;

    private ?int $studentId = null;

    private ?int $userId = null;

    private ?string $email = null;

    private ?string $fromName = null;

    private ?string $subject = null;

    private ?string $content = null;

    private ?string $featuredImage = null;

    private ?string $signature = null;

    /** @var list<array{filename: string, url: string}> */
    private array $attachments = [];

    private Priority $priority = Priority::Normal;

    public function eventId(string $eventId): self
    {
        $this->eventId = $eventId;

        return $this;
    }

    public function traceId(string $traceId): self
    {
        $this->traceId = $traceId;

        return $this;
    }

    public function noteId(?int $noteId): self
    {
        $this->noteId = $noteId;

        return $this;
    }

    public function schoolId(int $schoolId): self
    {
        $this->schoolId = $schoolId;

        return $this;
    }

    /** Pass 0 when no student applies (see docs/contracts/email-batch.md). */
    public function studentId(int $studentId): self
    {
        $this->studentId = $studentId;

        return $this;
    }

    public function userId(int $userId): self
    {
        $this->userId = $userId;

        return $this;
    }

    public function email(string $email): self
    {
        $this->email = $email;

        return $this;
    }

    public function fromName(?string $fromName): self
    {
        $this->fromName = $fromName;

        return $this;
    }

    public function subject(string $subject): self
    {
        $this->subject = $subject;

        return $this;
    }

    public function content(string $content): self
    {
        $this->content = $content;

        return $this;
    }

    public function featuredImage(?string $featuredImage): self
    {
        $this->featuredImage = $featuredImage;

        return $this;
    }

    public function signature(?string $signature): self
    {
        $this->signature = $signature;

        return $this;
    }

    public function attachment(string $filename, string $url): self
    {
        $this->attachments[] = ['filename' => $filename, 'url' => $url];

        return $this;
    }

    public function priority(Priority $priority): self
    {
        $this->priority = $priority;

        return $this;
    }

    public function build(): EmailBatchPayload
    {
        $errors = [];

        foreach (['schoolId', 'studentId', 'userId'] as $field) {
            if ($this->{$field} === null) {
                $errors[] = "{$field} is required";
            }
        }

        if ($this->email === null || filter_var($this->email, FILTER_VALIDATE_EMAIL) === false) {
            $errors[] = 'email is required and must be a valid email address';
        }

        if ($this->subject === null || trim($this->subject) === '') {
            $errors[] = 'subject is required and must be non-empty';
        }

        if ($this->content === null || trim($this->content) === '') {
            $errors[] = 'content is required and must be non-empty';
        }

        foreach ($this->attachments as $i => $attachment) {
            if ($attachment['filename'] === '' || $attachment['url'] === '') {
                $errors[] = "attachments[{$i}] must have non-empty filename and url";
            }
        }

        if ($errors !== []) {
            throw new InvalidPayloadException($errors);
        }

        return new EmailBatchPayload(
            eventId: $this->eventId ?? Str::uuid()->toString(),
            traceId: $this->traceId ?? Str::uuid()->toString(),
            noteId: $this->noteId,
            schoolId: $this->schoolId,
            studentId: $this->studentId,
            userId: $this->userId,
            email: $this->email,
            fromName: $this->fromName,
            subject: $this->subject,
            content: $this->content,
            featuredImage: $this->featuredImage,
            signature: $this->signature,
            attachments: $this->attachments,
            priority: $this->priority,
        );
    }
}
