<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads;

enum Priority: string
{
    case High = 'high';
    case Normal = 'normal';
}
