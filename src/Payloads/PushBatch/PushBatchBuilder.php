<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\PushBatch;

use Illuminate\Support\Str;
use SchoolAid\Notifier\Exceptions\InvalidPayloadException;
use SchoolAid\Notifier\Payloads\Priority;

final class PushBatchBuilder
{
    private ?string $eventId = null;

    private ?string $traceId = null;

    private ?int $noteId = null;

    private ?int $schoolId = null;

    private ?int $studentId = null;

    private ?int $userId = null;

    private ?string $title = null;

    private ?string $body = null;

    private ?string $imageUrl = null;

    private Priority $priority = Priority::Normal;

    /** @var list<mixed> */
    private array $devices = [];

    private ?string $notificationType = null;

    private ?string $itemId = null;

    /** @var array<string, mixed> */
    private array $extraData = [];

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

    public function title(string $title): self
    {
        $this->title = $title;

        return $this;
    }

    public function body(?string $body): self
    {
        $this->body = $body;

        return $this;
    }

    public function imageUrl(?string $imageUrl): self
    {
        $this->imageUrl = $imageUrl;

        return $this;
    }

    public function priority(Priority $priority): self
    {
        $this->priority = $priority;

        return $this;
    }

    /** @param list<string> $devices FCM tokens. */
    public function devices(array $devices): self
    {
        $this->devices = array_values($devices);

        return $this;
    }

    public function notificationType(string $notificationType): self
    {
        $this->notificationType = $notificationType;

        return $this;
    }

    public function itemId(string|int $itemId): self
    {
        $this->itemId = (string) $itemId;

        return $this;
    }

    /** @param array<string, mixed> $extra Extra data entries; scalar values are cast to string. */
    public function data(array $extra): self
    {
        $this->extraData = $extra;

        return $this;
    }

    public function build(): PushBatchPayload
    {
        $errors = [];

        foreach (['schoolId', 'studentId', 'userId'] as $field) {
            if ($this->{$field} === null) {
                $errors[] = "{$field} is required";
            }
        }

        if ($this->title === null || trim($this->title) === '') {
            $errors[] = 'title is required and must be non-empty';
        }

        if ($this->devices === []) {
            $errors[] = 'devices must be a non-empty list of FCM tokens';
        }

        foreach ($this->devices as $i => $device) {
            if (! is_string($device) || $device === '') {
                $errors[] = "devices[{$i}] must be a non-empty string";
            }
        }

        if ($this->notificationType === null || $this->notificationType === '') {
            $errors[] = 'notificationType is required and must be non-empty';
        }

        if ($this->itemId === null || $this->itemId === '') {
            $errors[] = 'itemId is required and must be non-empty';
        }

        $data = [];

        foreach ($this->extraData as $key => $value) {
            if (! is_scalar($value)) {
                $errors[] = "data.{$key} must be a scalar (FCM requires string values)";

                continue;
            }

            $data[$key] = is_bool($value) ? ($value ? 'true' : 'false') : (string) $value;
        }

        if ($errors !== []) {
            throw new InvalidPayloadException($errors);
        }

        $data['notification_type'] = $this->notificationType;
        $data['item_id'] = $this->itemId;
        $data['student_id'] = (string) $this->studentId;

        return new PushBatchPayload(
            eventId: $this->eventId ?? Str::uuid()->toString(),
            traceId: $this->traceId ?? Str::uuid()->toString(),
            noteId: $this->noteId,
            schoolId: $this->schoolId,
            studentId: $this->studentId,
            userId: $this->userId,
            title: $this->title,
            body: $this->body,
            imageUrl: $this->imageUrl,
            priority: $this->priority,
            devices: $this->devices,
            data: $data,
        );
    }
}
