<?php

declare(strict_types=1);

namespace SchoolAid\Notifier;

use Illuminate\Support\ServiceProvider;

final class NotifierServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__.'/../config/notifier.php', 'notifier');
    }

    public function boot(): void
    {
        $this->loadMigrationsFrom(__DIR__.'/../database/migrations');

        if ($this->app->runningInConsole()) {
            $this->publishes([
                __DIR__.'/../config/notifier.php' => config_path('notifier.php'),
            ], 'notifier-config');

            $this->publishes([
                __DIR__.'/../database/migrations' => database_path('migrations'),
            ], 'notifier-migrations');
        }
    }
}
