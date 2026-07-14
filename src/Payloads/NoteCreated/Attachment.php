<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\NoteCreated;

final readonly class Attachment
{
    public function __construct(
        public string $filename,
        public string $path,
        public string $url,
    ) {}

    /** @return array{filename: string, path: string, url: string} */
    public function toArray(): array
    {
        return ['filename' => $this->filename, 'path' => $this->path, 'url' => $this->url];
    }
}
