<?php

declare(strict_types=1);

use SchoolAid\Notifier\Payloads\Priority;

it('maps to the wire enum values', function () {
    expect(Priority::High->value)->toBe('high')
        ->and(Priority::Normal->value)->toBe('normal')
        ->and(Priority::cases())->toHaveCount(2);
});
