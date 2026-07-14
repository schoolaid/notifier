<?php

declare(strict_types=1);
use Opis\JsonSchema\Validator;
use SchoolAid\Notifier\Tests\TestCase;

uses(TestCase::class)->in('Feature');

function assertMatchesSchema(array $wire, string $schemaFile): void
{
    $schema = json_decode((string) file_get_contents(__DIR__.'/../resources/schemas/'.$schemaFile));
    $data = json_decode(json_encode($wire, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES));

    $result = (new Validator)->validate($data, $schema);

    expect($result->isValid())->toBeTrue(
        $result->isValid() ? '' : 'Schema violation: '.json_encode($result->error()?->args())
    );
}

/** Recursively drop null-valued keys so omit-when-null output compares equal to explicit-null examples. */
function normalizeNulls(array $value): array
{
    $out = [];

    foreach ($value as $k => $v) {
        if ($v === null) {
            continue;
        }

        $out[$k] = is_array($v) ? normalizeNulls($v) : $v;
    }

    return $out;
}
