<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Exceptions;

use RuntimeException;

final class MissingRdKafkaException extends RuntimeException
{
    public static function create(): self
    {
        return new self(
            'notifier.enabled is true but the rdkafka PHP extension is not installed. '.
            'Install ext-rdkafka or set NOTIFIER_ENABLED=false.'
        );
    }
}
