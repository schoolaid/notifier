<?php

declare(strict_types=1);

use Illuminate\Support\Facades\Facade;
use Illuminate\Support\ServiceProvider;

// Consumers load the package only through Laravel package discovery
// (composer.json extra.laravel); the Feature tests register the provider
// through testbench instead, so they can't catch a broken discovery block.

function discoveryBlock(): array
{
    $composer = json_decode((string) file_get_contents(__DIR__.'/../../composer.json'), true, flags: JSON_THROW_ON_ERROR);

    return $composer['extra']['laravel'] ?? [];
}

it('discovers at least one provider, and each one is a service provider', function () {
    $providers = discoveryBlock()['providers'] ?? [];

    expect($providers)->not->toBeEmpty();

    foreach ($providers as $provider) {
        expect(class_exists($provider))->toBeTrue("{$provider} does not exist")
            ->and(is_subclass_of($provider, ServiceProvider::class))->toBeTrue("{$provider} is not a ServiceProvider");
    }
});

it('aliases only facades that exist', function () {
    $aliases = discoveryBlock()['aliases'] ?? [];

    expect($aliases)->toHaveKey('Notifier');

    foreach ($aliases as $alias => $class) {
        expect(class_exists($class))->toBeTrue("{$alias} => {$class} does not exist")
            ->and(is_subclass_of($class, Facade::class))->toBeTrue("{$alias} => {$class} is not a Facade");
    }
});
