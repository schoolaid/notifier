<?php

declare(strict_types=1);

use SchoolAid\Notifier\Kafka\NullProducer;

it('is disabled and inert', function () {
    $p = new NullProducer();

    expect($p->isEnabled())->toBeFalse()
        ->and($p->produce('topic', 'key', '{}', []))->toBeFalse()
        ->and($p->flush(1000))->toBe(0)
        ->and($p->metrics())->toBe(['produced' => 0, 'failed' => 0]);
});
