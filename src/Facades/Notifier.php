<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Facades;

use Illuminate\Support\Facades\Facade;

/**
 * @method static \SchoolAid\Notifier\Results\PublishResult publish(\SchoolAid\Notifier\Contracts\Payload $payload)
 * @method static \SchoolAid\Notifier\Results\PublishResult publishBatch(array $payloads)
 * @method static void publishAsync(\SchoolAid\Notifier\Contracts\Payload|array $payloads, ?int $delaySeconds = null)
 * @method static bool isEnabled()
 *
 * @see \SchoolAid\Notifier\NotifierManager
 */
class Notifier extends Facade
{
    protected static function getFacadeAccessor(): string
    {
        return 'schoolaid.notifier';
    }
}
