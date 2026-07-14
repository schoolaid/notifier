<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Facades;

use Illuminate\Support\Facades\Facade;
use SchoolAid\Notifier\NotifierManager;
use SchoolAid\Notifier\Testing\NotifierFake;

/**
 * @method static \SchoolAid\Notifier\Results\PublishResult publish(\SchoolAid\Notifier\Contracts\Payload $payload)
 * @method static \SchoolAid\Notifier\Results\PublishResult publishBatch(array $payloads)
 * @method static void publishAsync(\SchoolAid\Notifier\Contracts\Payload|array $payloads, ?int $delaySeconds = null)
 * @method static bool isEnabled()
 * @method static array published(?string $class = null)
 * @method static void assertPublished(string $class, ?\Closure $callback = null)
 * @method static void assertPublishedCount(int $count, ?string $class = null)
 * @method static void assertNothingPublished()
 * @method static void assertPublishedSync(string $class)
 * @method static void assertPublishedAsync(string $class)
 *
 * @see NotifierManager
 */
class Notifier extends Facade
{
    protected static function getFacadeAccessor(): string
    {
        return 'schoolaid.notifier';
    }

    public static function fake(): NotifierFake
    {
        static::swap($fake = new NotifierFake);

        return $fake;
    }
}
