<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Logging;

use Illuminate\Database\Eloquent\Model;

final class NotificationLog extends Model
{
    public const UPDATED_AT = null;

    protected $guarded = [];

    public function getTable(): string
    {
        return (string) config('notifier.logging.table', 'notification_logs');
    }

    protected function casts(): array
    {
        return [
            'payload' => 'array',
            'occurred_at' => 'datetime',
        ];
    }
}
