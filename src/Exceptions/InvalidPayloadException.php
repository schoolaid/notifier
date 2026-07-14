<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Exceptions;

use InvalidArgumentException;

final class InvalidPayloadException extends InvalidArgumentException
{
    /** @param list<string> $errors */
    public function __construct(private readonly array $errors)
    {
        parent::__construct('Invalid payload: '.implode('; ', $errors));
    }

    /** @return list<string> */
    public function errors(): array
    {
        return $this->errors;
    }
}
