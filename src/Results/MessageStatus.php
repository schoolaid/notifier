<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Results;

enum MessageStatus: string
{
    case Published = 'published';
    case Failed = 'failed';
    case Skipped = 'skipped';
}
