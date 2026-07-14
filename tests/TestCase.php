<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Tests;

use Orchestra\Testbench\TestCase as Orchestra;
use SchoolAid\Notifier\NotifierServiceProvider;

abstract class TestCase extends Orchestra
{
    protected function getPackageProviders($app): array
    {
        return [NotifierServiceProvider::class];
    }

    protected function defineEnvironment($app): void
    {
        $app['config']->set('database.default', 'testing');
    }
}
