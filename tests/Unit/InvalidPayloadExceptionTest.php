<?php

declare(strict_types=1);

use SchoolAid\Notifier\Exceptions\InvalidPayloadException;

it('accumulates all errors and builds a readable message', function () {
    $e = new InvalidPayloadException(['title is required', 'devices must be a non-empty list']);

    expect($e->errors())->toBe(['title is required', 'devices must be a non-empty list'])
        ->and($e->getMessage())->toBe('Invalid payload: title is required; devices must be a non-empty list')
        ->and($e)->toBeInstanceOf(InvalidArgumentException::class);
});
