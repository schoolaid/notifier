<?php

declare(strict_types=1);

namespace SchoolAid\Notifier;

use Illuminate\Support\ServiceProvider;
use SchoolAid\Notifier\Contracts\DeliveryLogStore;
use SchoolAid\Notifier\Contracts\KafkaProducer;
use SchoolAid\Notifier\Kafka\NullProducer;
use SchoolAid\Notifier\Kafka\RdKafkaProducer;
use SchoolAid\Notifier\Logging\EloquentLogStore;

final class NotifierServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__.'/../config/notifier.php', 'notifier');

        $this->app->singleton(KafkaProducer::class, function ($app): KafkaProducer {
            return $app['config']->get('notifier.enabled') === true
                ? new RdKafkaProducer((array) $app['config']->get('notifier'))
                : new NullProducer();
        });

        $this->app->singleton(DeliveryLogStore::class, EloquentLogStore::class);

        $this->app->singleton('schoolaid.notifier', static fn ($app): NotifierManager => new NotifierManager(
            $app->make(KafkaProducer::class),
            $app->make(DeliveryLogStore::class),
            $app->make('config'),
        ));

        $this->app->alias('schoolaid.notifier', NotifierManager::class);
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
