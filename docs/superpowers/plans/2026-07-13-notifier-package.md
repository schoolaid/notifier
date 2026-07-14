# schoolaid/notifier Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the `schoolaid/notifier` Laravel package — validated payload DTOs, Kafka producer, sync/async dispatch, and audit logging — exactly as specified in `docs/` (design doc: `docs/superpowers/specs/2026-07-13-notifier-package-design.md`).

**Architecture:** Immutable payload DTOs built through validating builders (`note.created`, `push.batch`, `email.batch`), orchestrated by a `NotifierManager` behind a `Notifier` facade. Kafka access sits behind a `KafkaProducer` contract (`RdKafkaProducer` lazy-connect / `NullProducer` when disabled); every produced message is audited through a `DeliveryLogStore` contract. Contract tests validate serialization against JSON Schemas vendored from the Go repo.

**Tech Stack:** PHP ^8.2, Laravel ^11|^12 (`laravel/framework`), orchestra/testbench + Pest 3, opis/json-schema (dev-only), ext-rdkafka (suggest-only).

## Global Constraints

- Repo root = `/Users/edwinsandoval/Documents/Work/Said/schoolaid/notifier` — **all paths below are relative to it; run all commands from it.** This is a standalone package: plain `composer` / `vendor/bin/pest` CLI (NO sail — sail rules belong to schoolaid-admin, not here).
- Namespace `SchoolAid\Notifier\` → `src/` (PSR-4). Tests: `SchoolAid\Notifier\Tests\` → `tests/`.
- Every PHP file starts with `<?php` + `declare(strict_types=1);`.
- Classes `final`; DTOs/value objects `readonly`; PHP 8 constructor property promotion; explicit return types; PHPDoc array shapes for arrays. Curly braces always.
- Runtime dependency is `laravel/framework` only. `opis/json-schema` is dev-only. `ext-rdkafka` lives in `suggest` — **only `src/Kafka/RdKafkaProducer.php` may reference `RdKafka\*` symbols or `rdkafka` functions.**
- No `env()` outside `config/notifier.php`. No work in the service provider's `boot()` beyond publishing/loading assets.
- Wire JSON is always `json_encode($payload->toArray(), JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES)`.
- The docs under `docs/` are normative. Precedence on conflict: `docs/contracts/*.md` → vendored schemas → other docs. Do not silently resolve a conflict — flag it.
- Tests use testbench's in-memory sqlite only; never a real database.
- Commit after every task with conventional-commit messages ending in the `Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>` trailer.

## File Structure (locked by this plan)

```
composer.json  phpunit.xml.dist  pint.json(optional)  CHANGELOG.md
.github/workflows/tests.yml
config/notifier.php
database/migrations/2026_07_13_000001_create_notification_logs_table.php
resources/schemas/{note-created,push-batch,email-batch}.schema.json
resources/schemas/examples/note-created/*.json
src/
  NotifierServiceProvider.php        NotifierManager.php
  Facades/Notifier.php
  Contracts/{Payload,KafkaProducer,DeliveryLogStore}.php
  Payloads/Priority.php
  Payloads/NoteCreated/{NoteCreatedPayload,NoteCreatedBuilder,PushUser,EmailUser,Attachment}.php
  Payloads/PushBatch/{PushBatchPayload,PushBatchBuilder}.php
  Payloads/EmailBatch/{EmailBatchPayload,EmailBatchBuilder}.php
  Kafka/{RdKafkaProducer,NullProducer}.php
  Jobs/PublishNotificationJob.php
  Logging/{LogEntry,NotificationLog,EloquentLogStore}.php
  Results/{MessageStatus,MessageResult,PublishResult}.php
  Testing/NotifierFake.php
  Exceptions/{InvalidPayloadException,MissingRdKafkaException}.php
tests/
  Pest.php  TestCase.php
  Doubles/{FakeKafkaProducer,FakeLogStore}.php
  Unit/Payloads/{PushBatchPayloadTest,EmailBatchPayloadTest,NoteCreatedPayloadTest}.php
  Unit/{PriorityTest,InvalidPayloadExceptionTest}.php
  Unit/Results/PublishResultTest.php
  Unit/Kafka/{NullProducerTest,RdKafkaProducerTest}.php
  Contract/{PushBatchContractTest,EmailBatchContractTest,NoteCreatedContractTest}.php
  Feature/{ServiceProviderTest,NotifierManagerTest,EloquentLogStoreTest,PublishNotificationJobTest,NotifierFakeTest}.php
```

---

### Task 1: Package skeleton (composer, testbench, config, minimal provider)

**Files:**
- Create: `composer.json`, `phpunit.xml.dist`, `tests/TestCase.php`, `tests/Pest.php`, `config/notifier.php`, `src/NotifierServiceProvider.php`
- Test: `tests/Feature/ServiceProviderTest.php`

**Interfaces:**
- Consumes: nothing (first task).
- Produces: bootable testbench app with `NotifierServiceProvider` registered; `config('notifier.*')` available to every later task; `composer test` runs Pest.

- [ ] **Step 1: Create `composer.json`**

```json
{
  "name": "schoolaid/notifier",
  "type": "library",
  "description": "Producer SDK for the SchoolAid notification pipeline (Kafka)",
  "keywords": ["laravel", "kafka", "notifications", "schoolaid"],
  "license": "MIT",
  "authors": [
    { "name": "SchoolAid Development Team", "email": "dev@schoolaid.com" }
  ],
  "require": {
    "php": "^8.2",
    "laravel/framework": "^11.0|^12.0"
  },
  "require-dev": {
    "orchestra/testbench": "^9.0|^10.0",
    "pestphp/pest": "^3.0",
    "pestphp/pest-plugin-laravel": "^3.0",
    "opis/json-schema": "^2.3",
    "laravel/pint": "^1.13",
    "mockery/mockery": "^1.6"
  },
  "suggest": {
    "ext-rdkafka": "Required to produce to Kafka when notifier.enabled is true"
  },
  "autoload": {
    "psr-4": { "SchoolAid\\Notifier\\": "src/" }
  },
  "autoload-dev": {
    "psr-4": { "SchoolAid\\Notifier\\Tests\\": "tests/" }
  },
  "extra": {
    "laravel": {
      "providers": ["SchoolAid\\Notifier\\NotifierServiceProvider"],
      "aliases": { "Notifier": "SchoolAid\\Notifier\\Facades\\Notifier" }
    }
  },
  "config": {
    "optimize-autoloader": true,
    "preferred-install": "dist",
    "sort-packages": true,
    "allow-plugins": { "pestphp/pest-plugin": true }
  },
  "minimum-stability": "stable",
  "prefer-stable": true,
  "scripts": {
    "test": "pest",
    "format": "pint"
  }
}
```

- [ ] **Step 2: Install dependencies**

Run: `composer install`
Expected: installs Laravel 12.x + testbench 10.x + Pest 3.x without conflicts, generates `vendor/autoload.php`.

- [ ] **Step 3: Create `phpunit.xml.dist`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<phpunit xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         bootstrap="vendor/autoload.php"
         colors="true"
         cacheDirectory=".phpunit.cache">
    <testsuites>
        <testsuite name="Package">
            <directory>tests</directory>
        </testsuite>
    </testsuites>
</phpunit>
```

- [ ] **Step 4: Create `tests/TestCase.php` and `tests/Pest.php`**

`tests/TestCase.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Tests;

use Orchestra\Testbench\TestCase as Orchestra;
use SchoolAid\Notifier\NotifierServiceProvider;

abstract class TestCase extends Orchestra
{
    protected function getPackageProviders($app): array
    {
        return [NotifierServiceProvider::class];
    }

    protected function defineEnvironment($app): void
    {
        $app['config']->set('database.default', 'testing');
    }
}
```

`tests/Pest.php`:

```php
<?php

declare(strict_types=1);

uses(SchoolAid\Notifier\Tests\TestCase::class)->in('Feature');
```

(`Unit/` and `Contract/` tests run on Pest's plain PHPUnit base — payloads are framework-free by design.)

- [ ] **Step 5: Write the failing smoke test — `tests/Feature/ServiceProviderTest.php`**

```php
<?php

declare(strict_types=1);

it('merges the notifier config with expected defaults', function () {
    expect(config('notifier.enabled'))->toBeFalse()
        ->and(config('notifier.brokers'))->toBe('localhost:9092')
        ->and(config('notifier.topics.note_created'))->toBe('notifications.note.created')
        ->and(config('notifier.topics.note_created_priority'))->toBe('notifications.note.created.priority')
        ->and(config('notifier.topics.push_batch'))->toBe('notifications.push.batch')
        ->and(config('notifier.topics.email_batch'))->toBe('notifications.email.batch')
        ->and(config('notifier.queue.queue'))->toBe('notifications')
        ->and(config('notifier.queue.tries'))->toBe(3)
        ->and(config('notifier.logging.table'))->toBe('notification_logs')
        ->and(config('notifier.flush_timeout_ms'))->toBe(10000);
});
```

- [ ] **Step 6: Run test to verify it fails**

Run: `vendor/bin/pest tests/Feature/ServiceProviderTest.php`
Expected: FAIL — `Class "SchoolAid\Notifier\NotifierServiceProvider" not found`.

- [ ] **Step 7: Create `config/notifier.php`** (normative reference: `docs/configuration.md` — this is a verbatim implementation of it)

```php
<?php

declare(strict_types=1);

return [

    // Master switch. Off = NullProducer bound, publishes recorded as `skipped`.
    'enabled' => env('NOTIFIER_ENABLED', false),

    // Comma-separated broker list.
    'brokers' => env('NOTIFIER_KAFKA_BROKERS', 'localhost:9092'),

    // Logical topic key => real topic name. Payload classes reference the keys, never the names.
    'topics' => [
        'note_created'          => 'notifications.note.created',
        'note_created_priority' => 'notifications.note.created.priority',
        'push_batch'            => 'notifications.push.batch',
        'email_batch'           => 'notifications.email.batch',
    ],

    // Native librdkafka producer properties (real dotted keys, passed through as-is).
    // Values copied verbatim from schoolaid-admin's production tuning (checked 2026-07-13).
    // metadata.broker.list is NOT set here — RdKafkaProducer injects it from 'brokers'.
    'producer' => [
        'compression.type'                      => 'snappy',
        'enable.idempotence'                    => true,
        'acks'                                  => 'all',
        'retries'                               => 3,
        'max.in.flight.requests.per.connection' => 5,
        'linger.ms'                             => 20,
        'batch.num.messages'                    => 10000,
        'queue.buffering.max.kbytes'            => 16384,
        'request.timeout.ms'                    => 30000,
        'message.timeout.ms'                    => 60000,
        'client.id'                             => env('NOTIFIER_CLIENT_ID', 'schoolaid-notifier'),
        'security.protocol'                     => env('NOTIFIER_KAFKA_SECURITY_PROTOCOL', 'PLAINTEXT'),
    ],

    // Milliseconds the manager waits on flush() after a dispatch loop.
    'flush_timeout_ms' => 10000,

    // Queued path (publishAsync).
    'queue' => [
        'connection' => null,
        'queue'      => 'notifications',
        'tries'      => 3,
        'backoff'    => [10, 60, 300],
    ],

    // Audit log (see docs/logging.md).
    'logging' => [
        'enabled' => true,
        'table'   => 'notification_logs',
        'chunk'   => 500,
    ],
];
```

- [ ] **Step 8: Create `src/NotifierServiceProvider.php`** (minimal — bindings arrive in Tasks 11/12)

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier;

use Illuminate\Support\ServiceProvider;

final class NotifierServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__.'/../config/notifier.php', 'notifier');
    }

    public function boot(): void
    {
        if ($this->app->runningInConsole()) {
            $this->publishes([
                __DIR__.'/../config/notifier.php' => config_path('notifier.php'),
            ], 'notifier-config');
        }
    }
}
```

- [ ] **Step 9: Run test to verify it passes**

Run: `vendor/bin/pest tests/Feature/ServiceProviderTest.php`
Expected: PASS (1 test).

- [ ] **Step 10: Commit**

```bash
git add composer.json composer.lock phpunit.xml.dist tests/ config/ src/
git commit -m "feat: package skeleton with testbench, pest and notifier config

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 2: Core contracts and shared types (Payload, Priority, exceptions)

**Files:**
- Create: `src/Contracts/Payload.php`, `src/Payloads/Priority.php`, `src/Exceptions/InvalidPayloadException.php`, `src/Exceptions/MissingRdKafkaException.php`
- Test: `tests/Unit/PriorityTest.php`, `tests/Unit/InvalidPayloadExceptionTest.php`

**Interfaces:**
- Consumes: nothing.
- Produces (used by every payload/manager task):
  - `interface Payload { topicKey(): string; key(): string; headers(): array; toArray(): array; static contractVersion(): string; eventId(): string; traceId(): string; }`
  - `enum Priority: string { case High = 'high'; case Normal = 'normal'; }`
  - `InvalidPayloadException::__construct(array $errors)` + `errors(): array` (extends `InvalidArgumentException`)
  - `MissingRdKafkaException::create(): self` (extends `RuntimeException`)

- [ ] **Step 1: Write the failing tests**

`tests/Unit/PriorityTest.php`:

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Payloads\Priority;

it('maps to the wire enum values', function () {
    expect(Priority::High->value)->toBe('high')
        ->and(Priority::Normal->value)->toBe('normal')
        ->and(Priority::cases())->toHaveCount(2);
});
```

`tests/Unit/InvalidPayloadExceptionTest.php`:

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Exceptions\InvalidPayloadException;

it('accumulates all errors and builds a readable message', function () {
    $e = new InvalidPayloadException(['title is required', 'devices must be a non-empty list']);

    expect($e->errors())->toBe(['title is required', 'devices must be a non-empty list'])
        ->and($e->getMessage())->toBe('Invalid payload: title is required; devices must be a non-empty list')
        ->and($e)->toBeInstanceOf(InvalidArgumentException::class);
});
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `vendor/bin/pest tests/Unit`
Expected: FAIL — `Class ... not found` for both.

- [ ] **Step 3: Implement the four files**

`src/Contracts/Payload.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Contracts;

interface Payload
{
    /** Logical topic key resolved via config('notifier.topics.<key>'), e.g. 'note_created_priority'. */
    public function topicKey(): string;

    /** Kafka partition key. */
    public function key(): string;

    /** @return array<string, string> Kafka headers. Empty array allowed. */
    public function headers(): array;

    /** @return array<string, mixed> Exact wire shape (snake_case keys). */
    public function toArray(): array;

    /** Contract version this class implements, e.g. '1.0'. */
    public static function contractVersion(): string;

    public function eventId(): string;

    public function traceId(): string;
}
```

`src/Payloads/Priority.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads;

enum Priority: string
{
    case High = 'high';
    case Normal = 'normal';
}
```

`src/Exceptions/InvalidPayloadException.php`:

```php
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
```

`src/Exceptions/MissingRdKafkaException.php`:

```php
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `vendor/bin/pest tests/Unit`
Expected: PASS (2 tests).

- [ ] **Step 5: Commit**

```bash
git add src/Contracts src/Payloads src/Exceptions tests/Unit
git commit -m "feat: payload contract, priority enum and exception types

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 3: PushBatchPayload + builder

**Files:**
- Create: `src/Payloads/PushBatch/PushBatchPayload.php`, `src/Payloads/PushBatch/PushBatchBuilder.php`
- Test: `tests/Unit/Payloads/PushBatchPayloadTest.php`

**Interfaces:**
- Consumes: `Payload`, `Priority`, `InvalidPayloadException` (Task 2); `Illuminate\Support\Str::uuid()`.
- Produces: `PushBatchPayload::builder(): PushBatchBuilder`; builder methods `eventId(string)`, `traceId(string)`, `noteId(?int)`, `schoolId(int)`, `studentId(int)`, `userId(int)`, `title(string)`, `body(?string)`, `imageUrl(?string)`, `priority(Priority)`, `devices(array)`, `notificationType(string)`, `itemId(string|int)`, `data(array)` — all returning `self` — and `build(): PushBatchPayload`. Wire spec: `docs/contracts/push-batch.md`.

- [ ] **Step 1: Write the failing tests — `tests/Unit/Payloads/PushBatchPayloadTest.php`**

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Exceptions\InvalidPayloadException;
use SchoolAid\Notifier\Payloads\Priority;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;

function validPushBuilder(): \SchoolAid\Notifier\Payloads\PushBatch\PushBatchBuilder
{
    return PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->title('Nuevo permiso: Bus a bus')
        ->devices(['token-1', 'token-2'])
        ->notificationType('student_permission_created')
        ->itemId(789);
}

it('builds a valid payload with auto-generated identifiers and defaults', function () {
    $p = validPushBuilder()->build();
    $wire = $p->toArray();

    expect($p->eventId())->toBeUuid()
        ->and($p->traceId())->toBeUuid()
        ->and($wire['priority'])->toBe('normal')
        ->and($wire['devices'])->toBe(['token-1', 'token-2'])
        ->and($wire['data'])->toBe([
            'notification_type' => 'student_permission_created',
            'item_id' => '789',
            'student_id' => '456',
        ]);
});

it('exposes topic key, fan-out-format partition key and derived headers', function () {
    $p = validPushBuilder()->traceId('trace-x')->priority(Priority::High)->build();

    expect($p->topicKey())->toBe('push_batch')
        ->and($p->key())->toBe('456-12')
        ->and($p->headers())->toBe([
            'trace-id' => 'trace-x',
            'school-id' => '42',
            'priority' => 'high',
        ]);
});

it('omits note_id, body and image_url from the wire format when not set', function () {
    $wire = validPushBuilder()->build()->toArray();

    expect($wire)->not->toHaveKeys(['note_id', 'body', 'image_url']);
});

it('includes note_id, body and image_url when set', function () {
    $wire = validPushBuilder()->noteId(4821)->body('cuerpo')->imageUrl('https://x/img.png')->build()->toArray();

    expect($wire['note_id'])->toBe(4821)
        ->and($wire['body'])->toBe('cuerpo')
        ->and($wire['image_url'])->toBe('https://x/img.png');
});

it('casts scalar extra data values to strings', function () {
    $wire = validPushBuilder()->data(['count' => 3, 'flag' => true, 'note' => 'x'])->build()->toArray();

    expect($wire['data']['count'])->toBe('3')
        ->and($wire['data']['flag'])->toBe('true')
        ->and($wire['data']['note'])->toBe('x');
});

it('reserved data keys win over caller-supplied duplicates', function () {
    $wire = validPushBuilder()->data(['student_id' => '999'])->build()->toArray();

    expect($wire['data']['student_id'])->toBe('456');
});

it('accumulates all validation errors at once', function () {
    try {
        PushBatchPayload::builder()->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('schoolId is required')
            ->toContain('studentId is required')
            ->toContain('userId is required')
            ->toContain('title is required and must be non-empty')
            ->toContain('devices must be a non-empty list of FCM tokens')
            ->toContain('notificationType is required and must be non-empty')
            ->toContain('itemId is required and must be non-empty');
    }
});

it('rejects empty device tokens and non-scalar data values', function () {
    try {
        validPushBuilder()->devices(['ok', ''])->data(['bad' => ['array']])->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('devices[1] must be a non-empty string')
            ->toContain('data.bad must be a scalar (FCM requires string values)');
    }
});

it('survives a serialize/unserialize round trip (queued path)', function () {
    $p = validPushBuilder()->build();

    expect(unserialize(serialize($p))->toArray())->toBe($p->toArray());
});
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `vendor/bin/pest tests/Unit/Payloads/PushBatchPayloadTest.php`
Expected: FAIL — `Class "SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload" not found`.

- [ ] **Step 3: Implement `src/Payloads/PushBatch/PushBatchPayload.php`**

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\PushBatch;

use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\Payloads\Priority;

final readonly class PushBatchPayload implements Payload
{
    /**
     * @internal Use PushBatchPayload::builder().
     *
     * @param list<string> $devices
     * @param array<string, string> $data
     */
    public function __construct(
        public string $eventId,
        public string $traceId,
        public ?int $noteId,
        public int $schoolId,
        public int $studentId,
        public int $userId,
        public string $title,
        public ?string $body,
        public ?string $imageUrl,
        public Priority $priority,
        public array $devices,
        public array $data,
    ) {}

    public static function builder(): PushBatchBuilder
    {
        return new PushBatchBuilder();
    }

    public function topicKey(): string
    {
        return 'push_batch';
    }

    public function key(): string
    {
        return "{$this->studentId}-{$this->userId}";
    }

    public function headers(): array
    {
        return [
            'trace-id' => $this->traceId,
            'school-id' => (string) $this->schoolId,
            'priority' => $this->priority->value,
        ];
    }

    public function toArray(): array
    {
        $wire = [
            'event_id' => $this->eventId,
            'trace_id' => $this->traceId,
            'school_id' => $this->schoolId,
            'student_id' => $this->studentId,
            'user_id' => $this->userId,
            'title' => $this->title,
            'priority' => $this->priority->value,
            'devices' => $this->devices,
            'data' => $this->data,
        ];

        if ($this->noteId !== null) {
            $wire['note_id'] = $this->noteId;
        }

        if ($this->body !== null) {
            $wire['body'] = $this->body;
        }

        if ($this->imageUrl !== null) {
            $wire['image_url'] = $this->imageUrl;
        }

        return $wire;
    }

    public static function contractVersion(): string
    {
        return '1.0';
    }

    public function eventId(): string
    {
        return $this->eventId;
    }

    public function traceId(): string
    {
        return $this->traceId;
    }
}
```

- [ ] **Step 4: Implement `src/Payloads/PushBatch/PushBatchBuilder.php`**

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\PushBatch;

use Illuminate\Support\Str;
use SchoolAid\Notifier\Exceptions\InvalidPayloadException;
use SchoolAid\Notifier\Payloads\Priority;

final class PushBatchBuilder
{
    private ?string $eventId = null;

    private ?string $traceId = null;

    private ?int $noteId = null;

    private ?int $schoolId = null;

    private ?int $studentId = null;

    private ?int $userId = null;

    private ?string $title = null;

    private ?string $body = null;

    private ?string $imageUrl = null;

    private Priority $priority = Priority::Normal;

    /** @var list<mixed> */
    private array $devices = [];

    private ?string $notificationType = null;

    private ?string $itemId = null;

    /** @var array<string, mixed> */
    private array $extraData = [];

    public function eventId(string $eventId): self
    {
        $this->eventId = $eventId;

        return $this;
    }

    public function traceId(string $traceId): self
    {
        $this->traceId = $traceId;

        return $this;
    }

    public function noteId(?int $noteId): self
    {
        $this->noteId = $noteId;

        return $this;
    }

    public function schoolId(int $schoolId): self
    {
        $this->schoolId = $schoolId;

        return $this;
    }

    public function studentId(int $studentId): self
    {
        $this->studentId = $studentId;

        return $this;
    }

    public function userId(int $userId): self
    {
        $this->userId = $userId;

        return $this;
    }

    public function title(string $title): self
    {
        $this->title = $title;

        return $this;
    }

    public function body(?string $body): self
    {
        $this->body = $body;

        return $this;
    }

    public function imageUrl(?string $imageUrl): self
    {
        $this->imageUrl = $imageUrl;

        return $this;
    }

    public function priority(Priority $priority): self
    {
        $this->priority = $priority;

        return $this;
    }

    /** @param list<string> $devices FCM tokens. */
    public function devices(array $devices): self
    {
        $this->devices = array_values($devices);

        return $this;
    }

    public function notificationType(string $notificationType): self
    {
        $this->notificationType = $notificationType;

        return $this;
    }

    public function itemId(string|int $itemId): self
    {
        $this->itemId = (string) $itemId;

        return $this;
    }

    /** @param array<string, mixed> $extra Extra data entries; scalar values are cast to string. */
    public function data(array $extra): self
    {
        $this->extraData = $extra;

        return $this;
    }

    public function build(): PushBatchPayload
    {
        $errors = [];

        foreach (['schoolId', 'studentId', 'userId'] as $field) {
            if ($this->{$field} === null) {
                $errors[] = "{$field} is required";
            }
        }

        if ($this->title === null || trim($this->title) === '') {
            $errors[] = 'title is required and must be non-empty';
        }

        if ($this->devices === []) {
            $errors[] = 'devices must be a non-empty list of FCM tokens';
        }

        foreach ($this->devices as $i => $device) {
            if (! is_string($device) || $device === '') {
                $errors[] = "devices[{$i}] must be a non-empty string";
            }
        }

        if ($this->notificationType === null || $this->notificationType === '') {
            $errors[] = 'notificationType is required and must be non-empty';
        }

        if ($this->itemId === null || $this->itemId === '') {
            $errors[] = 'itemId is required and must be non-empty';
        }

        $data = [];

        foreach ($this->extraData as $key => $value) {
            if (! is_scalar($value)) {
                $errors[] = "data.{$key} must be a scalar (FCM requires string values)";

                continue;
            }

            $data[$key] = is_bool($value) ? ($value ? 'true' : 'false') : (string) $value;
        }

        if ($errors !== []) {
            throw new InvalidPayloadException($errors);
        }

        $data['notification_type'] = $this->notificationType;
        $data['item_id'] = $this->itemId;
        $data['student_id'] = (string) $this->studentId;

        return new PushBatchPayload(
            eventId: $this->eventId ?? Str::uuid()->toString(),
            traceId: $this->traceId ?? Str::uuid()->toString(),
            noteId: $this->noteId,
            schoolId: $this->schoolId,
            studentId: $this->studentId,
            userId: $this->userId,
            title: $this->title,
            body: $this->body,
            imageUrl: $this->imageUrl,
            priority: $this->priority,
            devices: $this->devices,
            data: $data,
        );
    }
}
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `vendor/bin/pest tests/Unit/Payloads/PushBatchPayloadTest.php`
Expected: PASS (9 tests).

- [ ] **Step 6: Commit**

```bash
git add src/Payloads/PushBatch tests/Unit/Payloads/PushBatchPayloadTest.php
git commit -m "feat: PushBatchPayload with validating builder

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 4: EmailBatchPayload + builder

**Files:**
- Create: `src/Payloads/EmailBatch/EmailBatchPayload.php`, `src/Payloads/EmailBatch/EmailBatchBuilder.php`
- Test: `tests/Unit/Payloads/EmailBatchPayloadTest.php`

**Interfaces:**
- Consumes: `Payload`, `Priority`, `InvalidPayloadException` (Task 2).
- Produces: `EmailBatchPayload::builder(): EmailBatchBuilder`; builder methods `eventId(string)`, `traceId(string)`, `noteId(?int)`, `schoolId(int)`, `studentId(int)`, `userId(int)`, `email(string)`, `subject(string)`, `content(string)`, `fromName(?string)`, `featuredImage(?string)`, `signature(?string)`, `attachment(string $filename, string $url)` (repeatable), `priority(Priority)` — all returning `self` — and `build(): EmailBatchPayload`. Wire spec: `docs/contracts/email-batch.md`.

- [ ] **Step 1: Write the failing tests — `tests/Unit/Payloads/EmailBatchPayloadTest.php`**

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Exceptions\InvalidPayloadException;
use SchoolAid\Notifier\Payloads\EmailBatch\EmailBatchPayload;
use SchoolAid\Notifier\Payloads\Priority;

function validEmailBuilder(): \SchoolAid\Notifier\Payloads\EmailBatch\EmailBatchBuilder
{
    return EmailBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->email('parent@example.com')
        ->subject('Permission approved')
        ->content('<p>Approved</p>');
}

it('builds a valid payload with auto identifiers and normal priority', function () {
    $p = validEmailBuilder()->build();
    $wire = $p->toArray();

    expect($p->eventId())->toBeUuid()
        ->and($p->traceId())->toBeUuid()
        ->and($wire['email'])->toBe('parent@example.com')
        ->and($wire['subject'])->toBe('Permission approved')
        ->and($wire['content'])->toBe('<p>Approved</p>')
        ->and($wire['priority'])->toBe('normal');
});

it('exposes topic key, email-suffixed partition key and derived headers', function () {
    $p = validEmailBuilder()->traceId('trace-y')->priority(Priority::High)->build();

    expect($p->topicKey())->toBe('email_batch')
        ->and($p->key())->toBe('456-12-email')
        ->and($p->headers())->toBe([
            'trace-id' => 'trace-y',
            'school-id' => '42',
            'priority' => 'high',
        ]);
});

it('omits optional fields from the wire format when not set', function () {
    $wire = validEmailBuilder()->build()->toArray();

    expect($wire)->not->toHaveKeys(['note_id', 'from_name', 'featured_image', 'signature', 'attachments']);
});

it('includes optional fields and attachments when set', function () {
    $wire = validEmailBuilder()
        ->noteId(4821)->fromName('School Office')->featuredImage('https://x/img.png')->signature('Ms. R')
        ->attachment('report.pdf', 'https://signed/report.pdf')
        ->build()->toArray();

    expect($wire['note_id'])->toBe(4821)
        ->and($wire['from_name'])->toBe('School Office')
        ->and($wire['attachments'])->toBe([['filename' => 'report.pdf', 'url' => 'https://signed/report.pdf']]);
});

it('supports the studentId 0 = no-student convention', function () {
    $p = validEmailBuilder()->studentId(0)->build();

    expect($p->key())->toBe('0-12-email')
        ->and($p->toArray()['student_id'])->toBe(0);
});

it('accumulates all validation errors at once', function () {
    try {
        EmailBatchPayload::builder()->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('schoolId is required')
            ->toContain('studentId is required')
            ->toContain('userId is required')
            ->toContain('email is required and must be a valid email address')
            ->toContain('subject is required and must be non-empty')
            ->toContain('content is required and must be non-empty');
    }
});

it('rejects invalid email addresses and empty attachment parts', function () {
    try {
        validEmailBuilder()->email('not-an-email')->attachment('', '')->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('email is required and must be a valid email address')
            ->toContain('attachments[0] must have non-empty filename and url');
    }
});

it('survives a serialize/unserialize round trip', function () {
    $p = validEmailBuilder()->attachment('a.pdf', 'https://signed/a.pdf')->build();

    expect(unserialize(serialize($p))->toArray())->toBe($p->toArray());
});
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `vendor/bin/pest tests/Unit/Payloads/EmailBatchPayloadTest.php`
Expected: FAIL — `Class "SchoolAid\Notifier\Payloads\EmailBatch\EmailBatchPayload" not found`.

- [ ] **Step 3: Implement `src/Payloads/EmailBatch/EmailBatchPayload.php`**

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\EmailBatch;

use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\Payloads\Priority;

final readonly class EmailBatchPayload implements Payload
{
    /**
     * @internal Use EmailBatchPayload::builder().
     *
     * @param list<array{filename: string, url: string}> $attachments
     */
    public function __construct(
        public string $eventId,
        public string $traceId,
        public ?int $noteId,
        public int $schoolId,
        public int $studentId,
        public int $userId,
        public string $email,
        public ?string $fromName,
        public string $subject,
        public string $content,
        public ?string $featuredImage,
        public ?string $signature,
        public array $attachments,
        public Priority $priority,
    ) {}

    public static function builder(): EmailBatchBuilder
    {
        return new EmailBatchBuilder();
    }

    public function topicKey(): string
    {
        return 'email_batch';
    }

    public function key(): string
    {
        return "{$this->studentId}-{$this->userId}-email";
    }

    public function headers(): array
    {
        return [
            'trace-id' => $this->traceId,
            'school-id' => (string) $this->schoolId,
            'priority' => $this->priority->value,
        ];
    }

    public function toArray(): array
    {
        $wire = [
            'event_id' => $this->eventId,
            'trace_id' => $this->traceId,
            'school_id' => $this->schoolId,
            'student_id' => $this->studentId,
            'user_id' => $this->userId,
            'email' => $this->email,
            'subject' => $this->subject,
            'content' => $this->content,
            'priority' => $this->priority->value,
        ];

        if ($this->noteId !== null) {
            $wire['note_id'] = $this->noteId;
        }

        if ($this->fromName !== null) {
            $wire['from_name'] = $this->fromName;
        }

        if ($this->featuredImage !== null) {
            $wire['featured_image'] = $this->featuredImage;
        }

        if ($this->signature !== null) {
            $wire['signature'] = $this->signature;
        }

        if ($this->attachments !== []) {
            $wire['attachments'] = $this->attachments;
        }

        return $wire;
    }

    public static function contractVersion(): string
    {
        return '1.0';
    }

    public function eventId(): string
    {
        return $this->eventId;
    }

    public function traceId(): string
    {
        return $this->traceId;
    }
}
```

- [ ] **Step 4: Implement `src/Payloads/EmailBatch/EmailBatchBuilder.php`**

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\EmailBatch;

use Illuminate\Support\Str;
use SchoolAid\Notifier\Exceptions\InvalidPayloadException;
use SchoolAid\Notifier\Payloads\Priority;

final class EmailBatchBuilder
{
    private ?string $eventId = null;

    private ?string $traceId = null;

    private ?int $noteId = null;

    private ?int $schoolId = null;

    private ?int $studentId = null;

    private ?int $userId = null;

    private ?string $email = null;

    private ?string $fromName = null;

    private ?string $subject = null;

    private ?string $content = null;

    private ?string $featuredImage = null;

    private ?string $signature = null;

    /** @var list<array{filename: string, url: string}> */
    private array $attachments = [];

    private Priority $priority = Priority::Normal;

    public function eventId(string $eventId): self
    {
        $this->eventId = $eventId;

        return $this;
    }

    public function traceId(string $traceId): self
    {
        $this->traceId = $traceId;

        return $this;
    }

    public function noteId(?int $noteId): self
    {
        $this->noteId = $noteId;

        return $this;
    }

    public function schoolId(int $schoolId): self
    {
        $this->schoolId = $schoolId;

        return $this;
    }

    /** Pass 0 when no student applies (see docs/contracts/email-batch.md). */
    public function studentId(int $studentId): self
    {
        $this->studentId = $studentId;

        return $this;
    }

    public function userId(int $userId): self
    {
        $this->userId = $userId;

        return $this;
    }

    public function email(string $email): self
    {
        $this->email = $email;

        return $this;
    }

    public function fromName(?string $fromName): self
    {
        $this->fromName = $fromName;

        return $this;
    }

    public function subject(string $subject): self
    {
        $this->subject = $subject;

        return $this;
    }

    public function content(string $content): self
    {
        $this->content = $content;

        return $this;
    }

    public function featuredImage(?string $featuredImage): self
    {
        $this->featuredImage = $featuredImage;

        return $this;
    }

    public function signature(?string $signature): self
    {
        $this->signature = $signature;

        return $this;
    }

    public function attachment(string $filename, string $url): self
    {
        $this->attachments[] = ['filename' => $filename, 'url' => $url];

        return $this;
    }

    public function priority(Priority $priority): self
    {
        $this->priority = $priority;

        return $this;
    }

    public function build(): EmailBatchPayload
    {
        $errors = [];

        foreach (['schoolId', 'studentId', 'userId'] as $field) {
            if ($this->{$field} === null) {
                $errors[] = "{$field} is required";
            }
        }

        if ($this->email === null || filter_var($this->email, FILTER_VALIDATE_EMAIL) === false) {
            $errors[] = 'email is required and must be a valid email address';
        }

        if ($this->subject === null || trim($this->subject) === '') {
            $errors[] = 'subject is required and must be non-empty';
        }

        if ($this->content === null || trim($this->content) === '') {
            $errors[] = 'content is required and must be non-empty';
        }

        foreach ($this->attachments as $i => $attachment) {
            if ($attachment['filename'] === '' || $attachment['url'] === '') {
                $errors[] = "attachments[{$i}] must have non-empty filename and url";
            }
        }

        if ($errors !== []) {
            throw new InvalidPayloadException($errors);
        }

        return new EmailBatchPayload(
            eventId: $this->eventId ?? Str::uuid()->toString(),
            traceId: $this->traceId ?? Str::uuid()->toString(),
            noteId: $this->noteId,
            schoolId: $this->schoolId,
            studentId: $this->studentId,
            userId: $this->userId,
            email: $this->email,
            fromName: $this->fromName,
            subject: $this->subject,
            content: $this->content,
            featuredImage: $this->featuredImage,
            signature: $this->signature,
            attachments: $this->attachments,
            priority: $this->priority,
        );
    }
}
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `vendor/bin/pest tests/Unit/Payloads/EmailBatchPayloadTest.php`
Expected: PASS (8 tests).

- [ ] **Step 6: Commit**

```bash
git add src/Payloads/EmailBatch tests/Unit/Payloads/EmailBatchPayloadTest.php
git commit -m "feat: EmailBatchPayload with validating builder

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 5: NoteCreatedPayload + value objects + builder

**Files:**
- Create: `src/Payloads/NoteCreated/PushUser.php`, `src/Payloads/NoteCreated/EmailUser.php`, `src/Payloads/NoteCreated/Attachment.php`, `src/Payloads/NoteCreated/NoteCreatedPayload.php`, `src/Payloads/NoteCreated/NoteCreatedBuilder.php`
- Test: `tests/Unit/Payloads/NoteCreatedPayloadTest.php`

**Interfaces:**
- Consumes: `Payload`, `InvalidPayloadException` (Task 2).
- Produces: `NoteCreatedPayload::builder(): NoteCreatedBuilder`; builder methods `note(int $noteId, int $schoolId, string $title, string $fromName, string $content, ?string $subject = null, bool $important = false, ?string $featuredImage = null, ?string $signature = null)`, `pushText(?array $title = null, ?array $body = null)`, `channels(array)`, `recipient(int $studentId)`, `pushUser(int $userId, string $language, array $devices)` (repeatable), `emailUser(int $userId, string $email)` (repeatable), `attachment(string $filename, string $path, string $url)` (repeatable), `metadata(int $userId, ?string $scheduledAt = null, ?string $createdAt = null)`, `traceId(string)`, `eventId(string)`, `timestamp(string)`, `onPriorityTopic(bool)` — all returning `self` — and `build(): NoteCreatedPayload`. Wire spec: `docs/contracts/note-created.md`.

- [ ] **Step 1: Write the failing tests — `tests/Unit/Payloads/NoteCreatedPayloadTest.php`**

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Exceptions\InvalidPayloadException;
use SchoolAid\Notifier\Payloads\NoteCreated\NoteCreatedPayload;

function validNoteBuilder(): \SchoolAid\Notifier\Payloads\NoteCreated\NoteCreatedBuilder
{
    return NoteCreatedPayload::builder()
        ->note(noteId: 4821, schoolId: 12, title: 'Field trip', fromName: 'Ms. Rodriguez', content: '<p>Details</p>')
        ->channels(['push', 'email'])
        ->recipient(studentId: 7391)
        ->pushUser(userId: 501, language: 'es', devices: ['fcm-1'])
        ->emailUser(userId: 501, email: 'parent@example.com')
        ->metadata(userId: 501);
}

it('builds a valid payload with auto identifiers, timestamps and envelope constants', function () {
    $wire = validNoteBuilder()->build()->toArray();

    expect($wire['version'])->toBe('1.0')
        ->and($wire['event_type'])->toBe('note.created')
        ->and($wire['event_id'])->toBeUuid()
        ->and($wire['timestamp'])->not->toBeEmpty()
        ->and($wire['note']['subject'])->toBe('Field trip')     // falls back to title
        ->and($wire['note']['important'])->toBeFalse()
        ->and($wire['recipient']['student_id'])->toBe(7391)
        ->and($wire['recipient']['users'])->toBe([['user_id' => 501, 'language' => 'es', 'devices' => ['fcm-1']]])
        ->and($wire['recipient']['email_users'])->toBe([['user_id' => 501, 'email' => 'parent@example.com']])
        ->and($wire['attachments'])->toBe([])
        ->and($wire['metadata']['user_id'])->toBe(501)
        ->and($wire['metadata']['scheduled_at'])->toBeNull();
});

it('routes to the normal topic by default and the priority topic when important', function () {
    expect(validNoteBuilder()->build()->topicKey())->toBe('note_created');

    $important = NoteCreatedPayload::builder()
        ->note(noteId: 1, schoolId: 12, title: 'T', fromName: 'F', content: 'C', important: true)
        ->channels(['push'])->recipient(studentId: 7391)
        ->pushUser(userId: 501, language: 'es', devices: ['fcm-1'])
        ->metadata(userId: 501)->build();

    expect($important->topicKey())->toBe('note_created_priority')
        ->and($important->toArray()['note']['important'])->toBeTrue();
});

it('lets onPriorityTopic override the important-based routing', function () {
    $p = NoteCreatedPayload::builder()
        ->note(noteId: 1, schoolId: 12, title: 'T', fromName: 'F', content: 'C', important: true)
        ->channels(['push'])->recipient(studentId: 7391)
        ->pushUser(userId: 501, language: 'es', devices: ['fcm-1'])
        ->metadata(userId: 501)
        ->onPriorityTopic(false)->build();

    expect($p->topicKey())->toBe('note_created')
        ->and($p->toArray()['note']['important'])->toBeTrue();
});

it('uses the student id as partition key and sets only the trace-id header', function () {
    $p = validNoteBuilder()->traceId('req-9f8e7d6c')->build();

    expect($p->key())->toBe('7391')
        ->and($p->headers())->toBe(['trace-id' => 'req-9f8e7d6c']);
});

it('includes push_title/push_body maps only when provided', function () {
    $without = validNoteBuilder()->build()->toArray();
    $with = validNoteBuilder()
        ->pushText(title: ['es' => 'Hola', 'en' => 'Hi'], body: ['es' => 'Cuerpo'])
        ->build()->toArray();

    expect($without['note'])->not->toHaveKeys(['push_title', 'push_body'])
        ->and($with['note']['push_title'])->toBe(['es' => 'Hola', 'en' => 'Hi'])
        ->and($with['note']['push_body'])->toBe(['es' => 'Cuerpo']);
});

it('requires push recipients with devices when the push channel is on', function () {
    try {
        NoteCreatedPayload::builder()
            ->note(noteId: 1, schoolId: 12, title: 'T', fromName: 'F', content: 'C')
            ->channels(['push'])->recipient(studentId: 7391)
            ->metadata(userId: 501)->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('channel "push" requires at least one pushUser(...)');
    }
});

it('requires email recipients when the email channel is on', function () {
    try {
        NoteCreatedPayload::builder()
            ->note(noteId: 1, schoolId: 12, title: 'T', fromName: 'F', content: 'C')
            ->channels(['email'])->recipient(studentId: 7391)
            ->metadata(userId: 501)->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('channel "email" requires at least one emailUser(...)');
    }
});

it('rejects invalid channels, duplicate channels and empty channel list', function () {
    try {
        validNoteBuilder()->channels([])->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('channels is required and must be a non-empty subset of ["push","email"]');
    }

    try {
        validNoteBuilder()->channels(['push', 'sms'])->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('channels contains invalid entries: sms');
    }

    try {
        validNoteBuilder()->channels(['push', 'push'])->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('channels contains duplicates');
    }
});

it('accumulates missing-section errors at once', function () {
    try {
        NoteCreatedPayload::builder()->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('note(...) is required')
            ->toContain('recipient(...) is required')
            ->toContain('metadata(...) is required')
            ->toContain('channels is required and must be a non-empty subset of ["push","email"]');
    }
});

it('rejects invalid email addresses and incomplete attachments', function () {
    try {
        validNoteBuilder()
            ->emailUser(userId: 502, email: 'nope')
            ->attachment(filename: 'a.pdf', path: '', url: 'https://x/a.pdf')
            ->build();
        $this->fail('Expected InvalidPayloadException');
    } catch (InvalidPayloadException $e) {
        expect($e->errors())->toContain('recipient.email_users[1].email is not a valid email address')
            ->toContain('attachments[0] must have non-empty filename, path and url');
    }
});

it('survives a serialize/unserialize round trip', function () {
    $p = validNoteBuilder()->attachment(filename: 'a.pdf', path: 'notes/a.pdf', url: 'https://signed/a.pdf')->build();

    expect(unserialize(serialize($p))->toArray())->toBe($p->toArray());
});
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `vendor/bin/pest tests/Unit/Payloads/NoteCreatedPayloadTest.php`
Expected: FAIL — `Class "SchoolAid\Notifier\Payloads\NoteCreated\NoteCreatedPayload" not found`.

- [ ] **Step 3: Implement the three value objects**

`src/Payloads/NoteCreated/PushUser.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\NoteCreated;

final readonly class PushUser
{
    /** @param list<string> $devices FCM tokens. */
    public function __construct(
        public int $userId,
        public string $language,
        public array $devices,
    ) {}

    /** @return array{user_id: int, language: string, devices: list<string>} */
    public function toArray(): array
    {
        return ['user_id' => $this->userId, 'language' => $this->language, 'devices' => $this->devices];
    }
}
```

`src/Payloads/NoteCreated/EmailUser.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\NoteCreated;

final readonly class EmailUser
{
    public function __construct(
        public int $userId,
        public string $email,
    ) {}

    /** @return array{user_id: int, email: string} */
    public function toArray(): array
    {
        return ['user_id' => $this->userId, 'email' => $this->email];
    }
}
```

`src/Payloads/NoteCreated/Attachment.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\NoteCreated;

final readonly class Attachment
{
    public function __construct(
        public string $filename,
        public string $path,
        public string $url,
    ) {}

    /** @return array{filename: string, path: string, url: string} */
    public function toArray(): array
    {
        return ['filename' => $this->filename, 'path' => $this->path, 'url' => $this->url];
    }
}
```

- [ ] **Step 4: Implement `src/Payloads/NoteCreated/NoteCreatedPayload.php`**

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\NoteCreated;

use SchoolAid\Notifier\Contracts\Payload;

final readonly class NoteCreatedPayload implements Payload
{
    /**
     * @internal Use NoteCreatedPayload::builder().
     *
     * @param array<string, string>|null $pushTitle
     * @param array<string, string>|null $pushBody
     * @param list<string> $channels
     * @param list<PushUser> $users
     * @param list<EmailUser> $emailUsers
     * @param list<Attachment> $attachments
     */
    public function __construct(
        public string $eventId,
        public string $timestamp,
        public int $noteId,
        public int $schoolId,
        public string $title,
        public string $subject,
        public string $fromName,
        public ?array $pushTitle,
        public ?array $pushBody,
        public string $content,
        public bool $important,
        public ?string $featuredImage,
        public ?string $signature,
        public array $channels,
        public int $studentId,
        public array $users,
        public array $emailUsers,
        public array $attachments,
        public string $traceId,
        public int $metadataUserId,
        public string $createdAt,
        public ?string $scheduledAt,
        public bool $onPriorityTopic,
    ) {}

    public static function builder(): NoteCreatedBuilder
    {
        return new NoteCreatedBuilder();
    }

    public function topicKey(): string
    {
        return $this->onPriorityTopic ? 'note_created_priority' : 'note_created';
    }

    public function key(): string
    {
        return (string) $this->studentId;
    }

    public function headers(): array
    {
        return ['trace-id' => $this->traceId];
    }

    public function toArray(): array
    {
        $note = [
            'note_id' => $this->noteId,
            'school_id' => $this->schoolId,
            'title' => $this->title,
            'subject' => $this->subject,
            'from_name' => $this->fromName,
            'content' => $this->content,
            'important' => $this->important,
            'channels' => $this->channels,
        ];

        if ($this->pushTitle !== null) {
            $note['push_title'] = $this->pushTitle;
        }

        if ($this->pushBody !== null) {
            $note['push_body'] = $this->pushBody;
        }

        if ($this->featuredImage !== null) {
            $note['featured_image'] = $this->featuredImage;
        }

        if ($this->signature !== null) {
            $note['signature'] = $this->signature;
        }

        return [
            'version' => self::contractVersion(),
            'event_type' => 'note.created',
            'event_id' => $this->eventId,
            'timestamp' => $this->timestamp,
            'note' => $note,
            'recipient' => [
                'student_id' => $this->studentId,
                'users' => array_map(static fn (PushUser $u): array => $u->toArray(), $this->users),
                'email_users' => array_map(static fn (EmailUser $u): array => $u->toArray(), $this->emailUsers),
            ],
            'attachments' => array_map(static fn (Attachment $a): array => $a->toArray(), $this->attachments),
            'metadata' => [
                'trace_id' => $this->traceId,
                'user_id' => $this->metadataUserId,
                'created_at' => $this->createdAt,
                'scheduled_at' => $this->scheduledAt,
            ],
        ];
    }

    public static function contractVersion(): string
    {
        return '1.0';
    }

    public function eventId(): string
    {
        return $this->eventId;
    }

    public function traceId(): string
    {
        return $this->traceId;
    }
}
```

- [ ] **Step 5: Implement `src/Payloads/NoteCreated/NoteCreatedBuilder.php`**

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Payloads\NoteCreated;

use DateTimeImmutable;
use Illuminate\Support\Str;
use SchoolAid\Notifier\Exceptions\InvalidPayloadException;

final class NoteCreatedBuilder
{
    private ?string $eventId = null;

    private ?string $timestamp = null;

    private ?string $traceId = null;

    private ?int $noteId = null;

    private ?int $schoolId = null;

    private ?string $title = null;

    private ?string $subject = null;

    private ?string $fromName = null;

    /** @var array<string, string>|null */
    private ?array $pushTitle = null;

    /** @var array<string, string>|null */
    private ?array $pushBody = null;

    private ?string $content = null;

    private bool $important = false;

    private ?string $featuredImage = null;

    private ?string $signature = null;

    /** @var list<string> */
    private array $channels = [];

    private ?int $studentId = null;

    /** @var list<PushUser> */
    private array $users = [];

    /** @var list<EmailUser> */
    private array $emailUsers = [];

    /** @var list<Attachment> */
    private array $attachments = [];

    private ?int $metadataUserId = null;

    private ?string $createdAt = null;

    private ?string $scheduledAt = null;

    private ?bool $onPriorityTopic = null;

    public function note(
        int $noteId,
        int $schoolId,
        string $title,
        string $fromName,
        string $content,
        ?string $subject = null,
        bool $important = false,
        ?string $featuredImage = null,
        ?string $signature = null,
    ): self {
        $this->noteId = $noteId;
        $this->schoolId = $schoolId;
        $this->title = $title;
        $this->fromName = $fromName;
        $this->content = $content;
        $this->subject = $subject;
        $this->important = $important;
        $this->featuredImage = $featuredImage;
        $this->signature = $signature;

        return $this;
    }

    /**
     * @param array<string, string>|null $title
     * @param array<string, string>|null $body
     */
    public function pushText(?array $title = null, ?array $body = null): self
    {
        $this->pushTitle = $title;
        $this->pushBody = $body;

        return $this;
    }

    /** @param list<string> $channels Subset of ['push', 'email']. */
    public function channels(array $channels): self
    {
        $this->channels = array_values($channels);

        return $this;
    }

    public function recipient(int $studentId): self
    {
        $this->studentId = $studentId;

        return $this;
    }

    /** @param list<string> $devices FCM tokens. */
    public function pushUser(int $userId, string $language, array $devices): self
    {
        $this->users[] = new PushUser($userId, $language, array_values($devices));

        return $this;
    }

    public function emailUser(int $userId, string $email): self
    {
        $this->emailUsers[] = new EmailUser($userId, $email);

        return $this;
    }

    public function attachment(string $filename, string $path, string $url): self
    {
        $this->attachments[] = new Attachment($filename, $path, $url);

        return $this;
    }

    public function metadata(int $userId, ?string $scheduledAt = null, ?string $createdAt = null): self
    {
        $this->metadataUserId = $userId;
        $this->scheduledAt = $scheduledAt;
        $this->createdAt = $createdAt;

        return $this;
    }

    public function traceId(string $traceId): self
    {
        $this->traceId = $traceId;

        return $this;
    }

    public function eventId(string $eventId): self
    {
        $this->eventId = $eventId;

        return $this;
    }

    public function timestamp(string $timestamp): self
    {
        $this->timestamp = $timestamp;

        return $this;
    }

    public function onPriorityTopic(bool $onPriorityTopic): self
    {
        $this->onPriorityTopic = $onPriorityTopic;

        return $this;
    }

    public function build(): NoteCreatedPayload
    {
        $errors = [];

        if ($this->noteId === null) {
            $errors[] = 'note(...) is required';
        }

        if ($this->studentId === null) {
            $errors[] = 'recipient(...) is required';
        }

        if ($this->metadataUserId === null) {
            $errors[] = 'metadata(...) is required';
        }

        if ($this->title !== null && trim($this->title) === '') {
            $errors[] = 'note.title must be non-empty';
        }

        if ($this->fromName !== null && trim($this->fromName) === '') {
            $errors[] = 'note.from_name must be non-empty';
        }

        if ($this->content !== null && trim($this->content) === '') {
            $errors[] = 'note.content must be non-empty';
        }

        if ($this->channels === []) {
            $errors[] = 'channels is required and must be a non-empty subset of ["push","email"]';
        } else {
            $invalid = array_diff($this->channels, ['push', 'email']);

            if ($invalid !== []) {
                $errors[] = 'channels contains invalid entries: '.implode(',', $invalid);
            }

            if (count($this->channels) !== count(array_unique($this->channels))) {
                $errors[] = 'channels contains duplicates';
            }
        }

        if (in_array('push', $this->channels, true)) {
            if ($this->users === []) {
                $errors[] = 'channel "push" requires at least one pushUser(...)';
            }

            foreach ($this->users as $i => $user) {
                if ($user->devices === []) {
                    $errors[] = "recipient.users[{$i}] must have at least one device token";
                }
            }
        }

        if (in_array('email', $this->channels, true) && $this->emailUsers === []) {
            $errors[] = 'channel "email" requires at least one emailUser(...)';
        }

        foreach ($this->emailUsers as $i => $user) {
            if (filter_var($user->email, FILTER_VALIDATE_EMAIL) === false) {
                $errors[] = "recipient.email_users[{$i}].email is not a valid email address";
            }
        }

        foreach ([['push_title', $this->pushTitle], ['push_body', $this->pushBody]] as [$name, $map]) {
            if ($map === null) {
                continue;
            }

            foreach ($map as $lang => $text) {
                if (! is_string($lang) || ! is_string($text)) {
                    $errors[] = "note.{$name} must be a map of language code => string";

                    break;
                }
            }
        }

        foreach ($this->attachments as $i => $attachment) {
            if ($attachment->filename === '' || $attachment->path === '' || $attachment->url === '') {
                $errors[] = "attachments[{$i}] must have non-empty filename, path and url";
            }
        }

        if ($errors !== []) {
            throw new InvalidPayloadException($errors);
        }

        $now = (new DateTimeImmutable())->format(DATE_ATOM);

        return new NoteCreatedPayload(
            eventId: $this->eventId ?? Str::uuid()->toString(),
            timestamp: $this->timestamp ?? $now,
            noteId: $this->noteId,
            schoolId: $this->schoolId,
            title: $this->title,
            subject: ($this->subject === null || trim($this->subject) === '') ? $this->title : $this->subject,
            fromName: $this->fromName,
            pushTitle: $this->pushTitle,
            pushBody: $this->pushBody,
            content: $this->content,
            important: $this->important,
            featuredImage: $this->featuredImage,
            signature: $this->signature,
            channels: $this->channels,
            studentId: $this->studentId,
            users: $this->users,
            emailUsers: $this->emailUsers,
            attachments: $this->attachments,
            traceId: $this->traceId ?? Str::uuid()->toString(),
            metadataUserId: $this->metadataUserId,
            createdAt: $this->createdAt ?? $now,
            scheduledAt: $this->scheduledAt,
            onPriorityTopic: $this->onPriorityTopic ?? $this->important,
        );
    }
}
```

- [ ] **Step 6: Run tests to verify they pass**

Run: `vendor/bin/pest tests/Unit/Payloads/NoteCreatedPayloadTest.php`
Expected: PASS (11 tests).

- [ ] **Step 7: Commit**

```bash
git add src/Payloads/NoteCreated tests/Unit/Payloads/NoteCreatedPayloadTest.php
git commit -m "feat: NoteCreatedPayload with value objects and validating builder

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 6: Vendor JSON Schemas + contract tests

**Files:**
- Create: `resources/schemas/note-created.schema.json`, `resources/schemas/push-batch.schema.json`, `resources/schemas/email-batch.schema.json`, `resources/schemas/examples/note-created/{push-and-email,push-only,email-only}.json`
- Test: `tests/Contract/PushBatchContractTest.php`, `tests/Contract/EmailBatchContractTest.php`, `tests/Contract/NoteCreatedContractTest.php`

**Interfaces:**
- Consumes: the three payload builders (Tasks 3–5); `opis/json-schema` (already in require-dev).
- Produces: vendored schemas that Task 14's CI runs against; a `schemaValidate()` + `normalizeNulls()` test helper pattern reused verbatim in the three contract test files.

- [ ] **Step 1: Vendor the canonical schemas and examples from the Go repo**

```bash
mkdir -p resources/schemas/examples/note-created
cp ../schoolaid-notifications/docs/contracts/external/note-created/schema.json resources/schemas/note-created.schema.json
cp ../schoolaid-notifications/docs/contracts/internal/push-batch/schema.json resources/schemas/push-batch.schema.json
cp ../schoolaid-notifications/docs/contracts/internal/email-batch/schema.json resources/schemas/email-batch.schema.json
cp ../schoolaid-notifications/docs/contracts/external/note-created/examples/*.json resources/schemas/examples/note-created/
```

Expected: 3 schemas + 3 example files copied.

- [ ] **Step 2: Apply the documented local patch (note_id optional)** — per the "Open point" in `docs/contracts/push-batch.md` / `docs/contracts/email-batch.md`

```bash
python3 - <<'EOF'
import json

for name in ('push-batch', 'email-batch'):
    path = f'resources/schemas/{name}.schema.json'
    with open(path) as f:
        schema = json.load(f)
    schema['required'] = [f for f in schema['required'] if f != 'note_id']
    schema['$comment'] = (
        'Locally patched by schoolaid/notifier: note_id removed from required, pending the '
        f'Go repo schema fix. See docs/contracts/{name}.md (Open point).'
    )
    with open(path, 'w') as f:
        json.dump(schema, f, indent=2)
        f.write('\n')
    print(f'{name}: required = {schema["required"]}')
EOF
```

Expected output: both `required` lists printed **without** `note_id`.

- [ ] **Step 3: Add the shared helpers to `tests/Pest.php`**

Helpers used by all three contract test files live in `tests/Pest.php` (Pest loads test files in directory/alphabetical order — a helper declared inside one test file is not reliably available to its siblings). Append to `tests/Pest.php`:

```php
function assertMatchesSchema(array $wire, string $schemaFile): void
{
    $schema = json_decode((string) file_get_contents(__DIR__.'/../resources/schemas/'.$schemaFile));
    $data = json_decode(json_encode($wire, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES));

    $result = (new Opis\JsonSchema\Validator())->validate($data, $schema);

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
```

- [ ] **Step 4: Write the failing contract tests**

`tests/Contract/PushBatchContractTest.php`:

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Payloads\Priority;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;

it('a full direct push payload validates against the vendored schema', function () {
    $wire = PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->noteId(4821)
        ->title('Nuevo permiso: Bus a bus')->body('Detalle')->imageUrl('https://x/img.png')
        ->devices(['token-1'])
        ->priority(Priority::High)
        ->notificationType('student_permission_created')->itemId(789)
        ->build()->toArray();

    assertMatchesSchema($wire, 'push-batch.schema.json');
});

it('a minimal payload without note_id validates against the patched schema', function () {
    $wire = PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->title('New permission')
        ->devices(['token-1'])
        ->notificationType('student_permission_created')->itemId('789')
        ->build()->toArray();

    expect($wire)->not->toHaveKey('note_id');
    assertMatchesSchema($wire, 'push-batch.schema.json');
});
```

`tests/Contract/EmailBatchContractTest.php`:

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Payloads\EmailBatch\EmailBatchPayload;
use SchoolAid\Notifier\Payloads\Priority;

it('a full direct email payload validates against the vendored schema', function () {
    $wire = EmailBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->noteId(4821)
        ->email('parent@example.com')->fromName('School Office')
        ->subject('Approved')->content('<p>Approved</p>')
        ->featuredImage('https://x/img.png')->signature('Ms. R')
        ->attachment('report.pdf', 'https://signed/report.pdf')
        ->priority(Priority::Normal)
        ->build()->toArray();

    assertMatchesSchema($wire, 'email-batch.schema.json');
});

it('a minimal no-student payload without note_id validates against the patched schema', function () {
    $wire = EmailBatchPayload::builder()
        ->schoolId(42)->studentId(0)->userId(12)
        ->email('staff@example.com')
        ->subject('Password reset')->content('<p>...</p>')
        ->build()->toArray();

    expect($wire)->not->toHaveKey('note_id');
    assertMatchesSchema($wire, 'email-batch.schema.json');
});
```

`tests/Contract/NoteCreatedContractTest.php`:

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Payloads\NoteCreated\NoteCreatedPayload;

it('every vendored canonical example validates against the vendored schema', function (string $file) {
    $example = json_decode(
        (string) file_get_contents(__DIR__.'/../../resources/schemas/examples/note-created/'.$file),
        associative: true
    );

    assertMatchesSchema($example, 'note-created.schema.json');
})->with(['push-and-email.json', 'push-only.json', 'email-only.json']);

it('a note payload with both channels validates against the vendored schema', function () {
    $wire = NoteCreatedPayload::builder()
        ->note(noteId: 4821, schoolId: 12, title: 'Assignment Due Tomorrow', fromName: 'Ms. Rodriguez',
            content: '<p>Reminder</p>', important: true, signature: 'Ms. Rodriguez — 5th Grade')
        ->pushText(title: ['es' => 'Tarea', 'en' => 'Assignment'], body: ['es' => 'Recordatorio'])
        ->channels(['push', 'email'])
        ->recipient(studentId: 7391)
        ->pushUser(userId: 501, language: 'es', devices: ['fcm-token-abc123'])
        ->emailUser(userId: 501, email: 'parent@example.com')
        ->metadata(userId: 501)
        ->build()->toArray();

    assertMatchesSchema($wire, 'note-created.schema.json');
});

it('reproduces the canonical push-and-email example field by field', function () {
    $example = json_decode(
        (string) file_get_contents(__DIR__.'/../../resources/schemas/examples/note-created/push-and-email.json'),
        associative: true
    );

    $payload = NoteCreatedPayload::builder()
        ->eventId($example['event_id'])
        ->timestamp($example['timestamp'])
        ->traceId($example['metadata']['trace_id'])
        ->note(
            noteId: $example['note']['note_id'],
            schoolId: $example['note']['school_id'],
            title: $example['note']['title'],
            fromName: $example['note']['from_name'],
            content: $example['note']['content'],
            subject: $example['note']['subject'],
            important: $example['note']['important'],
            signature: $example['note']['signature'],
        )
        ->pushText(title: $example['note']['push_title'], body: $example['note']['push_body'])
        ->channels($example['note']['channels'])
        ->recipient(studentId: $example['recipient']['student_id'])
        ->pushUser(
            userId: $example['recipient']['users'][0]['user_id'],
            language: $example['recipient']['users'][0]['language'],
            devices: $example['recipient']['users'][0]['devices'],
        )
        ->emailUser(
            userId: $example['recipient']['email_users'][0]['user_id'],
            email: $example['recipient']['email_users'][0]['email'],
        )
        ->metadata(userId: $example['metadata']['user_id'], createdAt: $example['metadata']['created_at'])
        ->build();

    expect(normalizeNulls($payload->toArray()))->toEqual(normalizeNulls($example))
        ->and($payload->topicKey())->toBe('note_created_priority');   // example note is important
    assertMatchesSchema($payload->toArray(), 'note-created.schema.json');
});
```

- [ ] **Step 5: Run the contract tests**

Run: `vendor/bin/pest tests/Contract`
Expected: PASS (9 tests, counting the 3-example dataset).
If a schema violation appears, the vendored schema is stricter than the builder output — **the schema wins**: adjust `toArray()`/builder, and if the schema contradicts `docs/contracts/*.md`, stop and flag it in the PR instead of silently resolving.

- [ ] **Step 6: Run the full suite**

Run: `vendor/bin/pest`
Expected: PASS (all tests from Tasks 1–6).

- [ ] **Step 7: Commit**

```bash
git add resources/schemas tests/Contract tests/Pest.php
git commit -m "feat: vendored contract schemas and contract tests

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 7: Results (MessageStatus, MessageResult, PublishResult)

**Files:**
- Create: `src/Results/MessageStatus.php`, `src/Results/MessageResult.php`, `src/Results/PublishResult.php`
- Test: `tests/Unit/Results/PublishResultTest.php`

**Interfaces:**
- Consumes: `Payload` (Task 2).
- Produces (used by manager, job, fake):
  - `enum MessageStatus: string { case Published = 'published'; case Failed = 'failed'; case Skipped = 'skipped'; }`
  - `MessageResult::__construct(Payload $payload, string $topic, MessageStatus $status, ?string $error = null)` — all promoted public readonly.
  - `PublishResult::__construct(array $messages)` with `allPublished(): bool`, `published(): array`, `failed(): array`, `skipped(): array`, `wasSkipped(): bool`.

- [ ] **Step 1: Write the failing tests — `tests/Unit/Results/PublishResultTest.php`**

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;
use SchoolAid\Notifier\Results\MessageResult;
use SchoolAid\Notifier\Results\MessageStatus;
use SchoolAid\Notifier\Results\PublishResult;

function pushResult(MessageStatus $status): MessageResult
{
    $payload = PushBatchPayload::builder()
        ->schoolId(1)->studentId(2)->userId(3)->title('t')->devices(['d'])
        ->notificationType('x')->itemId(1)->build();

    return new MessageResult($payload, 'notifications.push.batch', $status,
        $status === MessageStatus::Failed ? 'boom' : null);
}

it('partitions messages by status preserving order', function () {
    $r = new PublishResult([
        pushResult(MessageStatus::Published),
        pushResult(MessageStatus::Failed),
        pushResult(MessageStatus::Published),
    ]);

    expect($r->published())->toHaveCount(2)
        ->and($r->failed())->toHaveCount(1)
        ->and($r->skipped())->toHaveCount(0)
        ->and($r->failed()[0]->error)->toBe('boom')
        ->and($r->allPublished())->toBeFalse()
        ->and($r->wasSkipped())->toBeFalse();
});

it('reports allPublished when every message succeeded', function () {
    $r = new PublishResult([pushResult(MessageStatus::Published)]);

    expect($r->allPublished())->toBeTrue();
});

it('reports wasSkipped only when every message was skipped', function () {
    $allSkipped = new PublishResult([pushResult(MessageStatus::Skipped), pushResult(MessageStatus::Skipped)]);
    $mixed = new PublishResult([pushResult(MessageStatus::Skipped), pushResult(MessageStatus::Published)]);
    $empty = new PublishResult([]);

    expect($allSkipped->wasSkipped())->toBeTrue()
        ->and($mixed->wasSkipped())->toBeFalse()
        ->and($empty->wasSkipped())->toBeFalse();
});
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `vendor/bin/pest tests/Unit/Results`
Expected: FAIL — `Class "SchoolAid\Notifier\Results\MessageResult" not found`.

- [ ] **Step 3: Implement the three files**

`src/Results/MessageStatus.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Results;

enum MessageStatus: string
{
    case Published = 'published';
    case Failed = 'failed';
    case Skipped = 'skipped';
}
```

`src/Results/MessageResult.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Results;

use SchoolAid\Notifier\Contracts\Payload;

final readonly class MessageResult
{
    public function __construct(
        public Payload $payload,
        public string $topic,
        public MessageStatus $status,
        public ?string $error = null,
    ) {}
}
```

`src/Results/PublishResult.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Results;

final readonly class PublishResult
{
    /** @param list<MessageResult> $messages */
    public function __construct(public array $messages) {}

    public function allPublished(): bool
    {
        return $this->failed() === [] && $this->skipped() === [];
    }

    /** @return list<MessageResult> */
    public function published(): array
    {
        return $this->byStatus(MessageStatus::Published);
    }

    /** @return list<MessageResult> */
    public function failed(): array
    {
        return $this->byStatus(MessageStatus::Failed);
    }

    /** @return list<MessageResult> */
    public function skipped(): array
    {
        return $this->byStatus(MessageStatus::Skipped);
    }

    public function wasSkipped(): bool
    {
        return $this->messages !== [] && count($this->skipped()) === count($this->messages);
    }

    /** @return list<MessageResult> */
    private function byStatus(MessageStatus $status): array
    {
        return array_values(array_filter(
            $this->messages,
            static fn (MessageResult $m): bool => $m->status === $status,
        ));
    }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `vendor/bin/pest tests/Unit/Results`
Expected: PASS (3 tests).

- [ ] **Step 5: Commit**

```bash
git add src/Results tests/Unit/Results
git commit -m "feat: publish result types

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 8: KafkaProducer contract + NullProducer

**Files:**
- Create: `src/Contracts/KafkaProducer.php`, `src/Kafka/NullProducer.php`
- Test: `tests/Unit/Kafka/NullProducerTest.php`

**Interfaces:**
- Consumes: nothing new.
- Produces (used by RdKafkaProducer, manager, test doubles):

```php
interface KafkaProducer
{
    /** @param array<string, string> $headers */
    public function produce(string $topic, string $key, string $json, array $headers): bool;
    public function flush(int $timeoutMs): int;   // messages still pending after the wait
    public function isEnabled(): bool;
    /** @return array{produced: int, failed: int} */
    public function metrics(): array;
}
```

- [ ] **Step 1: Write the failing test — `tests/Unit/Kafka/NullProducerTest.php`**

```php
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `vendor/bin/pest tests/Unit/Kafka/NullProducerTest.php`
Expected: FAIL — `Class "SchoolAid\Notifier\Kafka\NullProducer" not found`.

- [ ] **Step 3: Implement both files**

`src/Contracts/KafkaProducer.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Contracts;

interface KafkaProducer
{
    /**
     * Produce one message. True on enqueue success, false on failure.
     * MUST NOT throw for broker/enqueue errors; MAY throw MissingRdKafkaException
     * on first call if the extension is absent while the producer is enabled.
     *
     * @param array<string, string> $headers
     */
    public function produce(string $topic, string $key, string $json, array $headers): bool;

    /** Wait up to $timeoutMs for outstanding messages. Returns how many are still pending. */
    public function flush(int $timeoutMs): int;

    public function isEnabled(): bool;

    /** @return array{produced: int, failed: int} Counters since this instance was created. */
    public function metrics(): array;
}
```

`src/Kafka/NullProducer.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Kafka;

use SchoolAid\Notifier\Contracts\KafkaProducer;

final class NullProducer implements KafkaProducer
{
    public function produce(string $topic, string $key, string $json, array $headers): bool
    {
        return false;
    }

    public function flush(int $timeoutMs): int
    {
        return 0;
    }

    public function isEnabled(): bool
    {
        return false;
    }

    public function metrics(): array
    {
        return ['produced' => 0, 'failed' => 0];
    }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `vendor/bin/pest tests/Unit/Kafka/NullProducerTest.php`
Expected: PASS (1 test).

- [ ] **Step 5: Commit**

```bash
git add src/Contracts/KafkaProducer.php src/Kafka tests/Unit/Kafka
git commit -m "feat: KafkaProducer contract and NullProducer

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 9: RdKafkaProducer (lazy connect, guarded tests)

**Files:**
- Create: `src/Kafka/RdKafkaProducer.php`
- Test: `tests/Unit/Kafka/RdKafkaProducerTest.php`

**Interfaces:**
- Consumes: `KafkaProducer` (Task 8), `MissingRdKafkaException` (Task 2). Constructor takes the **full** `config('notifier')` array: `new RdKafkaProducer(array $config)` reading `$config['brokers']` and `$config['producer']`.
- Produces: the enabled producer Task 11 binds. Normative reference: `docs/kafka.md` (lazy connect is the point — NO connection at construct time).

- [ ] **Step 1: Write the guarded tests — `tests/Unit/Kafka/RdKafkaProducerTest.php`**

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Exceptions\MissingRdKafkaException;
use SchoolAid\Notifier\Kafka\RdKafkaProducer;

function producerConfig(): array
{
    return [
        'brokers' => '127.0.0.1:19092',   // deliberately unreachable
        'producer' => [
            'compression.type' => 'snappy',
            'enable.idempotence' => true,
            'message.timeout.ms' => 1000,
        ],
    ];
}

it('constructs without the extension and without connecting', function () {
    $p = new RdKafkaProducer(producerConfig());

    expect($p->isEnabled())->toBeTrue()
        ->and($p->metrics())->toBe(['produced' => 0, 'failed' => 0]);
});

it('throws MissingRdKafkaException on first produce when the extension is absent', function () {
    $p = new RdKafkaProducer(producerConfig());
    $p->produce('t', 'k', '{}', []);
})->throws(MissingRdKafkaException::class)
    ->skip(extension_loaded('rdkafka'), 'ext-rdkafka IS installed; the missing-extension path cannot run');

it('flush before any produce returns zero pending', function () {
    $p = new RdKafkaProducer(producerConfig());

    expect($p->flush(100))->toBe(0);
});

it('enqueues to an unreachable broker without throwing and counts the produce', function () {
    $p = new RdKafkaProducer(producerConfig());

    $ok = $p->produce('notifications.push.batch', 'k', '{"a":1}', ['trace-id' => 'x']);

    expect($ok)->toBeTrue()                       // enqueue succeeds; delivery fails later
        ->and($p->metrics()['produced'])->toBe(1);
})->skip(! extension_loaded('rdkafka'), 'ext-rdkafka not installed');
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `vendor/bin/pest tests/Unit/Kafka/RdKafkaProducerTest.php`
Expected: FAIL — `Class "SchoolAid\Notifier\Kafka\RdKafkaProducer" not found` (plus one skip, depending on the local extension).

- [ ] **Step 3: Implement `src/Kafka/RdKafkaProducer.php`**

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Kafka;

use Illuminate\Support\Facades\Log;
use SchoolAid\Notifier\Contracts\KafkaProducer;
use SchoolAid\Notifier\Exceptions\MissingRdKafkaException;
use Throwable;

final class RdKafkaProducer implements KafkaProducer
{
    private ?\RdKafka\Producer $producer = null;

    /** @var array<string, \RdKafka\ProducerTopic> */
    private array $topics = [];

    private int $produced = 0;

    private int $failed = 0;

    /** @param array<string, mixed> $config The full config('notifier') array. */
    public function __construct(private readonly array $config) {}

    public function isEnabled(): bool
    {
        return true;
    }

    public function produce(string $topic, string $key, string $json, array $headers): bool
    {
        try {
            $producer = $this->connect();
            $handle = $this->topics[$topic] ??= $producer->newTopic($topic);

            $handle->producev(RD_KAFKA_PARTITION_UA, 0, $json, $key, $headers);
            $producer->poll(0);

            $this->produced++;

            return true;
        } catch (MissingRdKafkaException $e) {
            throw $e;
        } catch (Throwable $e) {
            $this->failed++;
            Log::warning('notifier: kafka produce failed', ['topic' => $topic, 'error' => $e->getMessage()]);

            return false;
        }
    }

    public function flush(int $timeoutMs): int
    {
        if ($this->producer === null) {
            return 0;
        }

        $this->producer->flush($timeoutMs);

        return $this->producer->getOutQLen();
    }

    public function metrics(): array
    {
        return ['produced' => $this->produced, 'failed' => $this->failed];
    }

    private function connect(): \RdKafka\Producer
    {
        if ($this->producer !== null) {
            return $this->producer;
        }

        if (! extension_loaded('rdkafka')) {
            throw MissingRdKafkaException::create();
        }

        $conf = new \RdKafka\Conf();
        $conf->set('metadata.broker.list', (string) ($this->config['brokers'] ?? 'localhost:9092'));

        foreach (($this->config['producer'] ?? []) as $key => $value) {
            $conf->set($key, is_bool($value) ? ($value ? 'true' : 'false') : (string) $value);
        }

        $conf->setDrMsgCb(function ($kafka, $message): void {
            if ($message->err !== RD_KAFKA_RESP_ERR_NO_ERROR) {
                $this->failed++;
                Log::warning('notifier: kafka delivery failed', [
                    'topic' => $message->topic_name,
                    'error' => rd_kafka_err2str($message->err),
                ]);
            }
        });

        return $this->producer = new \RdKafka\Producer($conf);
    }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `vendor/bin/pest tests/Unit/Kafka/RdKafkaProducerTest.php`
Expected: PASS with skips — without the extension: 3 pass, 1 skipped; with it: 3 pass, 1 skipped (the missing-extension test).

- [ ] **Step 5: Commit**

```bash
git add src/Kafka/RdKafkaProducer.php tests/Unit/Kafka/RdKafkaProducerTest.php
git commit -m "feat: lazy-connect RdKafkaProducer

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 10: Audit logging (LogEntry, DeliveryLogStore, migration, model, EloquentLogStore)

**Files:**
- Create: `src/Logging/LogEntry.php`, `src/Contracts/DeliveryLogStore.php`, `database/migrations/2026_07_13_000001_create_notification_logs_table.php`, `src/Logging/NotificationLog.php`, `src/Logging/EloquentLogStore.php`
- Modify: `src/NotifierServiceProvider.php` (load + publish migrations)
- Test: `tests/Feature/EloquentLogStoreTest.php`

**Interfaces:**
- Consumes: config (Task 1).
- Produces (used by manager, doubles, admin's future custom store):
  - `LogEntry::__construct(string $eventId, string $traceId, string $topic, string $partitionKey, string $payloadJson, string $status, ?string $error, ?int $schoolId, string $occurredAt)` — all promoted public readonly; `$status` is a `MessageStatus->value` string; `$occurredAt` is ISO 8601.
  - `interface DeliveryLogStore { /** @param list<LogEntry> $entries */ public function record(array $entries): void; }` — `record()` MUST NOT throw.
  - Eloquent model `NotificationLog` over the configurable table.

- [ ] **Step 1: Write the failing tests — `tests/Feature/EloquentLogStoreTest.php`**

```php
<?php

declare(strict_types=1);

use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Schema;
use SchoolAid\Notifier\Logging\EloquentLogStore;
use SchoolAid\Notifier\Logging\LogEntry;
use SchoolAid\Notifier\Logging\NotificationLog;

uses(RefreshDatabase::class);

function logEntry(string $eventId = 'evt-1', string $status = 'published'): LogEntry
{
    return new LogEntry(
        eventId: $eventId,
        traceId: 'req-9f8e7d6c',
        topic: 'notifications.push.batch',
        partitionKey: '456-12',
        payloadJson: '{"event_id":"evt-1"}',
        status: $status,
        error: $status === 'failed' ? 'boom' : null,
        schoolId: 42,
        occurredAt: '2026-07-13T14:30:00-06:00',
    );
}

it('creates the notification_logs table from the package migration', function () {
    expect(Schema::hasTable('notification_logs'))->toBeTrue();
});

it('records entries as append-only rows', function () {
    (new EloquentLogStore())->record([logEntry(), logEntry('evt-2', 'failed')]);

    $rows = NotificationLog::query()->orderBy('id')->get();

    expect($rows)->toHaveCount(2)
        ->and($rows[0]->event_id)->toBe('evt-1')
        ->and($rows[0]->status)->toBe('published')
        ->and($rows[0]->school_id)->toBe(42)
        ->and($rows[0]->payload)->toBe(['event_id' => 'evt-1'])
        ->and($rows[1]->status)->toBe('failed')
        ->and($rows[1]->error)->toBe('boom');
});

it('does nothing when logging is disabled', function () {
    config()->set('notifier.logging.enabled', false);

    (new EloquentLogStore())->record([logEntry()]);

    expect(NotificationLog::query()->count())->toBe(0);
});

it('never throws, even when the table is missing', function () {
    Schema::drop('notification_logs');

    (new EloquentLogStore())->record([logEntry()]);
})->throwsNoExceptions();
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `vendor/bin/pest tests/Feature/EloquentLogStoreTest.php`
Expected: FAIL — `Class "SchoolAid\Notifier\Logging\LogEntry" not found`.

- [ ] **Step 3: Implement the value object and contract**

`src/Logging/LogEntry.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Logging;

final readonly class LogEntry
{
    public function __construct(
        public string $eventId,
        public string $traceId,
        public string $topic,
        public string $partitionKey,
        public string $payloadJson,
        public string $status,
        public ?string $error,
        public ?int $schoolId,
        public string $occurredAt,
    ) {}
}
```

`src/Contracts/DeliveryLogStore.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Contracts;

use SchoolAid\Notifier\Logging\LogEntry;

interface DeliveryLogStore
{
    /**
     * Persist one row per entry. Implementations MUST NOT throw —
     * a logging failure must never turn a successful produce into an error.
     *
     * @param list<LogEntry> $entries
     */
    public function record(array $entries): void;
}
```

- [ ] **Step 4: Create the migration — `database/migrations/2026_07_13_000001_create_notification_logs_table.php`**

(`trace_id`/`event_id` are `string(64)`, not `uuid` — the canonical examples use non-UUID trace ids like `"req-9f8e7d6c"`, and callers may override `eventId`.)

```php
<?php

declare(strict_types=1);

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create($this->tableName(), function (Blueprint $table): void {
            $table->id();
            $table->string('event_id', 64)->index();
            $table->string('trace_id', 64)->index();
            $table->string('topic')->index();
            $table->string('partition_key');
            $table->json('payload');
            $table->string('status', 16)->index();
            $table->text('error')->nullable();
            $table->unsignedBigInteger('school_id')->nullable()->index();
            $table->timestamp('occurred_at');
            $table->timestamp('created_at')->nullable();
        });
    }

    public function down(): void
    {
        Schema::dropIfExists($this->tableName());
    }

    private function tableName(): string
    {
        return (string) config('notifier.logging.table', 'notification_logs');
    }
};
```

- [ ] **Step 5: Implement model and store**

`src/Logging/NotificationLog.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Logging;

use Illuminate\Database\Eloquent\Model;

final class NotificationLog extends Model
{
    public const UPDATED_AT = null;

    protected $guarded = [];

    public function getTable(): string
    {
        return (string) config('notifier.logging.table', 'notification_logs');
    }

    protected function casts(): array
    {
        return [
            'payload' => 'array',
            'occurred_at' => 'datetime',
        ];
    }
}
```

`src/Logging/EloquentLogStore.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Logging;

use Illuminate\Support\Carbon;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;
use SchoolAid\Notifier\Contracts\DeliveryLogStore;
use Throwable;

final class EloquentLogStore implements DeliveryLogStore
{
    public function record(array $entries): void
    {
        if ($entries === [] || config('notifier.logging.enabled', true) !== true) {
            return;
        }

        try {
            $now = Carbon::now();

            $rows = array_map(static fn (LogEntry $e): array => [
                'event_id' => $e->eventId,
                'trace_id' => $e->traceId,
                'topic' => $e->topic,
                'partition_key' => $e->partitionKey,
                'payload' => $e->payloadJson,
                'status' => $e->status,
                'error' => $e->error,
                'school_id' => $e->schoolId,
                'occurred_at' => Carbon::parse($e->occurredAt)->toDateTimeString(),
                'created_at' => $now,
            ], $entries);

            $table = (string) config('notifier.logging.table', 'notification_logs');
            $chunkSize = max(1, (int) config('notifier.logging.chunk', 500));

            foreach (array_chunk($rows, $chunkSize) as $chunk) {
                DB::table($table)->insert($chunk);
            }
        } catch (Throwable $e) {
            Log::warning('notifier: failed to record delivery log', [
                'error' => $e->getMessage(),
                'entries' => count($entries),
            ]);
        }
    }
}
```

- [ ] **Step 6: Register migrations in the provider**

In `src/NotifierServiceProvider.php`, replace the `boot()` method with:

```php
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
```

- [ ] **Step 7: Run tests to verify they pass**

Run: `vendor/bin/pest tests/Feature/EloquentLogStoreTest.php`
Expected: PASS (4 tests).

- [ ] **Step 8: Commit**

```bash
git add src/Logging src/Contracts/DeliveryLogStore.php database/ src/NotifierServiceProvider.php tests/Feature/EloquentLogStoreTest.php
git commit -m "feat: audit logging with DeliveryLogStore contract and Eloquent default

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 11: NotifierManager + container bindings + facade

**Files:**
- Create: `src/NotifierManager.php`, `src/Facades/Notifier.php`, `tests/Doubles/FakeKafkaProducer.php`, `tests/Doubles/FakeLogStore.php`
- Modify: `src/NotifierServiceProvider.php` (bindings), `docs/kafka.md` (one-sentence flush-semantics sync, see Step 6)
- Test: `tests/Feature/NotifierManagerTest.php`

**Interfaces:**
- Consumes: `Payload`, `KafkaProducer`, `NullProducer`, `RdKafkaProducer`, `DeliveryLogStore`, `LogEntry`, `MessageStatus`, `MessageResult`, `PublishResult` (Tasks 2–10); `Illuminate\Contracts\Config\Repository`.
- Produces (used by job, fake, apps):
  - `NotifierManager::__construct(KafkaProducer $producer, DeliveryLogStore $logStore, Illuminate\Contracts\Config\Repository $config)`
  - `publish(Payload $payload): PublishResult`, `publishBatch(array $payloads): PublishResult`, `isEnabled(): bool`, and the shared internal `dispatch(array $payloads): PublishResult` (public — the job calls it; `publishAsync` arrives in Task 12).
  - Container: singleton accessor `'schoolaid.notifier'` aliased to `NotifierManager::class`; `Facades\Notifier` facade.

- [ ] **Step 1: Create the reusable test doubles**

`tests/Doubles/FakeKafkaProducer.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Tests\Doubles;

use SchoolAid\Notifier\Contracts\KafkaProducer;

final class FakeKafkaProducer implements KafkaProducer
{
    /** @var list<array{topic: string, key: string, json: string, headers: array<string, string>}> */
    public array $messages = [];

    public int $flushes = 0;

    public bool $enabled = true;

    /** @var list<string> produce() returns false for these partition keys */
    public array $failKeys = [];

    public function produce(string $topic, string $key, string $json, array $headers): bool
    {
        $this->messages[] = ['topic' => $topic, 'key' => $key, 'json' => $json, 'headers' => $headers];

        return ! in_array($key, $this->failKeys, true);
    }

    public function flush(int $timeoutMs): int
    {
        $this->flushes++;

        return 0;
    }

    public function isEnabled(): bool
    {
        return $this->enabled;
    }

    public function metrics(): array
    {
        return ['produced' => count($this->messages), 'failed' => 0];
    }
}
```

`tests/Doubles/FakeLogStore.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Tests\Doubles;

use SchoolAid\Notifier\Contracts\DeliveryLogStore;
use SchoolAid\Notifier\Logging\LogEntry;

final class FakeLogStore implements DeliveryLogStore
{
    /** @var list<LogEntry> */
    public array $entries = [];

    public function record(array $entries): void
    {
        $this->entries = [...$this->entries, ...$entries];
    }
}
```

- [ ] **Step 2: Write the failing tests — `tests/Feature/NotifierManagerTest.php`**

```php
<?php

declare(strict_types=1);

use SchoolAid\Notifier\Contracts\DeliveryLogStore;
use SchoolAid\Notifier\Contracts\KafkaProducer;
use SchoolAid\Notifier\Kafka\NullProducer;
use SchoolAid\Notifier\NotifierManager;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;
use SchoolAid\Notifier\Tests\Doubles\FakeKafkaProducer;
use SchoolAid\Notifier\Tests\Doubles\FakeLogStore;

function pushPayload(int $userId = 12): \SchoolAid\Notifier\Contracts\Payload
{
    return PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId($userId)
        ->title('t')->devices(['d'])
        ->notificationType('x')->itemId(1)
        ->build();
}

function makeManager(?FakeKafkaProducer $producer = null, ?FakeLogStore $store = null): NotifierManager
{
    return new NotifierManager(
        $producer ?? new FakeKafkaProducer(),
        $store ?? new FakeLogStore(),
        app('config'),
    );
}

it('publishes one payload: resolves topic, produces, flushes once, logs published', function () {
    $producer = new FakeKafkaProducer();
    $store = new FakeLogStore();
    $payload = pushPayload();

    $result = makeManager($producer, $store)->publish($payload);

    expect($result->allPublished())->toBeTrue()
        ->and($producer->messages)->toHaveCount(1)
        ->and($producer->messages[0]['topic'])->toBe('notifications.push.batch')
        ->and($producer->messages[0]['key'])->toBe('456-12')
        ->and($producer->messages[0]['json'])->toBe(json_encode($payload->toArray(), JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES))
        ->and($producer->messages[0]['headers'])->toBe($payload->headers())
        ->and($producer->flushes)->toBe(1)
        ->and($store->entries)->toHaveCount(1)
        ->and($store->entries[0]->status)->toBe('published')
        ->and($store->entries[0]->schoolId)->toBe(42)
        ->and($store->entries[0]->eventId)->toBe($payload->eventId());
});

it('publishBatch flushes once for many payloads and preserves order', function () {
    $producer = new FakeKafkaProducer();

    $result = makeManager($producer)->publishBatch([pushPayload(1), pushPayload(2), pushPayload(3)]);

    expect($result->messages)->toHaveCount(3)
        ->and($producer->flushes)->toBe(1)
        ->and($result->messages[0]->payload->key())->toBe('456-1')
        ->and($result->messages[2]->payload->key())->toBe('456-3');
});

it('isolates per-message failures without aborting the batch', function () {
    $producer = new FakeKafkaProducer();
    $producer->failKeys = ['456-2'];
    $store = new FakeLogStore();

    $result = makeManager($producer, $store)->publishBatch([pushPayload(1), pushPayload(2), pushPayload(3)]);

    expect($result->published())->toHaveCount(2)
        ->and($result->failed())->toHaveCount(1)
        ->and($result->failed()[0]->payload->key())->toBe('456-2')
        ->and($result->failed()[0]->error)->not->toBeNull()
        ->and($store->entries)->toHaveCount(3)
        ->and($store->entries[1]->status)->toBe('failed');
});

it('skips every message when the producer is disabled, still logging them', function () {
    $producer = new FakeKafkaProducer();
    $producer->enabled = false;
    $store = new FakeLogStore();

    $result = makeManager($producer, $store)->publishBatch([pushPayload(1), pushPayload(2)]);

    expect($result->wasSkipped())->toBeTrue()
        ->and($producer->messages)->toBe([])          // short-circuit: produce never called
        ->and($producer->flushes)->toBe(0)
        ->and($store->entries)->toHaveCount(2)
        ->and($store->entries[0]->status)->toBe('skipped');
});

it('throws LogicException for an unconfigured topic key', function () {
    config()->set('notifier.topics', []);

    makeManager()->publish(pushPayload());
})->throws(LogicException::class);

it('binds NullProducer and the manager singleton when disabled (default)', function () {
    expect(app(KafkaProducer::class))->toBeInstanceOf(NullProducer::class)
        ->and(app('schoolaid.notifier'))->toBeInstanceOf(NotifierManager::class)
        ->and(app('schoolaid.notifier'))->toBe(app(NotifierManager::class))
        ->and(app('schoolaid.notifier')->isEnabled())->toBeFalse();
});

it('resolves the manager through the facade', function () {
    expect(SchoolAid\Notifier\Facades\Notifier::isEnabled())->toBeFalse();
});
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `vendor/bin/pest tests/Feature/NotifierManagerTest.php`
Expected: FAIL — `Class "SchoolAid\Notifier\NotifierManager" not found`.

- [ ] **Step 4: Implement `src/NotifierManager.php`**

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier;

use DateTimeImmutable;
use Illuminate\Contracts\Config\Repository;
use Illuminate\Support\Facades\Log;
use LogicException;
use SchoolAid\Notifier\Contracts\DeliveryLogStore;
use SchoolAid\Notifier\Contracts\KafkaProducer;
use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\Logging\LogEntry;
use SchoolAid\Notifier\Results\MessageResult;
use SchoolAid\Notifier\Results\MessageStatus;
use SchoolAid\Notifier\Results\PublishResult;

final class NotifierManager
{
    public function __construct(
        private readonly KafkaProducer $producer,
        private readonly DeliveryLogStore $logStore,
        private readonly Repository $config,
    ) {}

    /** Inline (sync) produce. The audit row exists before this returns. */
    public function publish(Payload $payload): PublishResult
    {
        return $this->dispatch([$payload]);
    }

    /**
     * Inline produce of many payloads with a single flush.
     *
     * @param list<Payload> $payloads
     */
    public function publishBatch(array $payloads): PublishResult
    {
        return $this->dispatch($payloads);
    }

    public function isEnabled(): bool
    {
        return $this->producer->isEnabled();
    }

    /**
     * Shared dispatch loop: used by publish, publishBatch and PublishNotificationJob.
     *
     * @param list<Payload> $payloads
     */
    public function dispatch(array $payloads): PublishResult
    {
        $enabled = $this->producer->isEnabled();
        $results = [];
        $entries = [];

        foreach ($payloads as $payload) {
            $topic = $this->resolveTopic($payload->topicKey());
            $json = json_encode($payload->toArray(), JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);

            if (! $enabled) {
                $status = MessageStatus::Skipped;
                $error = null;
            } else {
                $ok = $this->producer->produce($topic, $payload->key(), $json, $payload->headers());
                $status = $ok ? MessageStatus::Published : MessageStatus::Failed;
                $error = $ok ? null : 'kafka produce failed (see log channel)';
            }

            $results[] = new MessageResult($payload, $topic, $status, $error);
            $entries[] = new LogEntry(
                eventId: $payload->eventId(),
                traceId: $payload->traceId(),
                topic: $topic,
                partitionKey: $payload->key(),
                payloadJson: $json,
                status: $status->value,
                error: $error,
                schoolId: $this->extractSchoolId($payload),
                occurredAt: (new DateTimeImmutable())->format(DATE_ATOM),
            );
        }

        if ($enabled && $payloads !== []) {
            $pending = $this->producer->flush((int) $this->config->get('notifier.flush_timeout_ms', 10000));

            if ($pending > 0) {
                Log::warning("notifier: {$pending} message(s) still pending after flush timeout");
            }
        }

        $this->logStore->record($entries);

        return new PublishResult($results);
    }

    private function resolveTopic(string $topicKey): string
    {
        $topic = $this->config->get("notifier.topics.{$topicKey}");

        if (! is_string($topic) || $topic === '') {
            throw new LogicException(
                "notifier: no topic configured for key '{$topicKey}' — add it to config/notifier.php 'topics'."
            );
        }

        return $topic;
    }

    private function extractSchoolId(Payload $payload): ?int
    {
        $headers = $payload->headers();

        if (isset($headers['school-id'])) {
            return (int) $headers['school-id'];
        }

        $schoolId = $payload->toArray()['note']['school_id'] ?? null;

        return is_int($schoolId) ? $schoolId : null;
    }
}
```

- [ ] **Step 5: Implement the facade and the provider bindings**

`src/Facades/Notifier.php`:

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Facades;

use Illuminate\Support\Facades\Facade;

/**
 * @method static \SchoolAid\Notifier\Results\PublishResult publish(\SchoolAid\Notifier\Contracts\Payload $payload)
 * @method static \SchoolAid\Notifier\Results\PublishResult publishBatch(array $payloads)
 * @method static bool isEnabled()
 *
 * @see \SchoolAid\Notifier\NotifierManager
 */
class Notifier extends Facade
{
    protected static function getFacadeAccessor(): string
    {
        return 'schoolaid.notifier';
    }
}
```

(Not `final`: Task 13 relies on `Facade::swap()`, and app test doubles may extend it. This is the one intentional exception to the classes-are-final constraint, matching Laravel's own facades.)

In `src/NotifierServiceProvider.php`, replace `register()` with:

```php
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
```

with these imports added at the top of the file:

```php
use SchoolAid\Notifier\Contracts\DeliveryLogStore;
use SchoolAid\Notifier\Contracts\KafkaProducer;
use SchoolAid\Notifier\Kafka\NullProducer;
use SchoolAid\Notifier\Kafka\RdKafkaProducer;
use SchoolAid\Notifier\Logging\EloquentLogStore;
```

- [ ] **Step 6: Sync `docs/kafka.md` with the implemented flush semantics**

In `docs/kafka.md`, replace:

```
Error reporting contract: `produce()` returning `false` (or messages still pending after `flush()`) is what the manager translates into `MessageResult::Failed`. The producer logs the underlying rdkafka error itself (Laravel log channel, `warning`).
```

with:

```
Error reporting contract: `produce()` returning `false` is what the manager translates into `MessageResult::Failed`. Messages still pending after `flush()` cannot be attributed to a specific payload, so the manager logs a warning with the pending count and the producer's delivery-report callback counts them in `metrics()['failed']` — they are NOT retroactively marked failed in results or audit rows.
```

- [ ] **Step 7: Run tests to verify they pass**

Run: `vendor/bin/pest tests/Feature/NotifierManagerTest.php` then `vendor/bin/pest`
Expected: PASS (7 tests; full suite green).

- [ ] **Step 8: Commit**

```bash
git add src/NotifierManager.php src/Facades src/NotifierServiceProvider.php tests/Doubles tests/Feature/NotifierManagerTest.php docs/kafka.md
git commit -m "feat: NotifierManager with facade and container bindings

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 12: PublishNotificationJob + publishAsync

**Files:**
- Create: `src/Jobs/PublishNotificationJob.php`
- Modify: `src/NotifierManager.php` (add `publishAsync`), `src/Facades/Notifier.php` (docblock line)
- Test: `tests/Feature/PublishNotificationJobTest.php`

**Interfaces:**
- Consumes: `NotifierManager::dispatch()` (Task 11), config `notifier.queue.*` (Task 1).
- Produces:
  - `PublishNotificationJob::__construct(array $payloads)` (`list<Payload>`, public property `$payloads`) — self-configures queue/connection/tries/backoff from config; `handle(NotifierManager $manager): void`.
  - `NotifierManager::publishAsync(Payload|array $payloads, ?int $delaySeconds = null): void`.

- [ ] **Step 1: Write the failing tests — `tests/Feature/PublishNotificationJobTest.php`**

```php
<?php

declare(strict_types=1);

use Illuminate\Support\Facades\Queue;
use SchoolAid\Notifier\Facades\Notifier;
use SchoolAid\Notifier\Jobs\PublishNotificationJob;
use SchoolAid\Notifier\NotifierManager;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;
use SchoolAid\Notifier\Tests\Doubles\FakeKafkaProducer;
use SchoolAid\Notifier\Tests\Doubles\FakeLogStore;

function asyncPayload(): \SchoolAid\Notifier\Contracts\Payload
{
    return PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->title('t')->devices(['d'])
        ->notificationType('x')->itemId(1)
        ->build();
}

it('publishAsync pushes the job onto the configured queue', function () {
    Queue::fake();

    Notifier::publishAsync(asyncPayload());

    Queue::assertPushedOn('notifications', PublishNotificationJob::class, function (PublishNotificationJob $job) {
        return count($job->payloads) === 1
            && $job->tries === 3
            && $job->backoff === [10, 60, 300]
            && $job->delay === null;
    });
});

it('publishAsync accepts arrays and a delay', function () {
    Queue::fake();

    Notifier::publishAsync([asyncPayload(), asyncPayload()], delaySeconds: 300);

    Queue::assertPushed(PublishNotificationJob::class, function (PublishNotificationJob $job) {
        return count($job->payloads) === 2 && $job->delay === 300;
    });
});

it('handle() runs the shared dispatch path', function () {
    $producer = new FakeKafkaProducer();
    $store = new FakeLogStore();
    $manager = new NotifierManager($producer, $store, app('config'));

    (new PublishNotificationJob([asyncPayload(), asyncPayload()]))->handle($manager);

    expect($producer->messages)->toHaveCount(2)
        ->and($producer->flushes)->toBe(1)
        ->and($store->entries)->toHaveCount(2);
});

it('the job survives serialization with payloads intact', function () {
    $payload = asyncPayload();
    $job = new PublishNotificationJob([$payload]);

    $thawed = unserialize(serialize($job));

    expect($thawed->payloads[0]->toArray())->toBe($payload->toArray());
});
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `vendor/bin/pest tests/Feature/PublishNotificationJobTest.php`
Expected: FAIL — `Class "SchoolAid\Notifier\Jobs\PublishNotificationJob" not found`.

- [ ] **Step 3: Implement `src/Jobs/PublishNotificationJob.php`**

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Jobs;

use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\SerializesModels;
use Illuminate\Support\Facades\Log;
use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\NotifierManager;
use Throwable;

final class PublishNotificationJob implements ShouldQueue
{
    use Dispatchable;
    use InteractsWithQueue;
    use Queueable;
    use SerializesModels;

    public int $tries;

    /** @var list<int> */
    public array $backoff;

    /** @param list<Payload> $payloads */
    public function __construct(public array $payloads)
    {
        $this->tries = (int) config('notifier.queue.tries', 3);
        $this->backoff = array_values((array) config('notifier.queue.backoff', [10, 60, 300]));
        $this->onQueue((string) config('notifier.queue.queue', 'notifications'));

        $connection = config('notifier.queue.connection');

        if (is_string($connection) && $connection !== '') {
            $this->onConnection($connection);
        }
    }

    public function handle(NotifierManager $manager): void
    {
        $manager->dispatch($this->payloads);
    }

    public function failed(Throwable $e): void
    {
        Log::error('notifier: publish job failed permanently', [
            'error' => $e->getMessage(),
            'payloads' => count($this->payloads),
        ]);
    }
}
```

- [ ] **Step 4: Add `publishAsync` to `src/NotifierManager.php`**

Insert after `publishBatch()` (import `SchoolAid\Notifier\Jobs\PublishNotificationJob` and `Illuminate\Contracts\Bus\Dispatcher`):

```php
    /**
     * Queued produce via PublishNotificationJob. Outcome lands in the audit log.
     *
     * @param Payload|list<Payload> $payloads
     */
    public function publishAsync(Payload|array $payloads, ?int $delaySeconds = null): void
    {
        $job = new PublishNotificationJob(is_array($payloads) ? array_values($payloads) : [$payloads]);

        if ($delaySeconds !== null && $delaySeconds > 0) {
            $job->delay($delaySeconds);
        }

        app(Dispatcher::class)->dispatch($job);
    }
```

Add to the facade docblock in `src/Facades/Notifier.php`:

```php
 * @method static void publishAsync(\SchoolAid\Notifier\Contracts\Payload|array $payloads, ?int $delaySeconds = null)
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `vendor/bin/pest tests/Feature/PublishNotificationJobTest.php` then `vendor/bin/pest`
Expected: PASS (4 tests; full suite green).

- [ ] **Step 6: Commit**

```bash
git add src/Jobs src/NotifierManager.php src/Facades/Notifier.php tests/Feature/PublishNotificationJobTest.php
git commit -m "feat: queued publish path via PublishNotificationJob

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 13: NotifierFake + Notifier::fake()

**Files:**
- Create: `src/Testing/NotifierFake.php`
- Modify: `src/Facades/Notifier.php` (add `fake()`)
- Test: `tests/Feature/NotifierFakeTest.php`

**Interfaces:**
- Consumes: `Payload`, `MessageResult`, `MessageStatus`, `PublishResult` (Tasks 2, 7); PHPUnit `Assert`.
- Produces (the app-facing test API from `docs/testing.md`): `Notifier::fake(): NotifierFake`; fake methods `publish`, `publishBatch`, `publishAsync`, `isEnabled` (mirrors the manager) plus `published(?string $class = null): array`, `assertPublished(string $class, ?Closure $callback = null)`, `assertPublishedCount(int $count, ?string $class = null)`, `assertNothingPublished()`, `assertPublishedSync(string $class)`, `assertPublishedAsync(string $class)`.

- [ ] **Step 1: Write the failing tests — `tests/Feature/NotifierFakeTest.php`**

```php
<?php

declare(strict_types=1);

use PHPUnit\Framework\AssertionFailedError;
use SchoolAid\Notifier\Facades\Notifier;
use SchoolAid\Notifier\Payloads\EmailBatch\EmailBatchPayload;
use SchoolAid\Notifier\Payloads\PushBatch\PushBatchPayload;

function fakePush(int $itemId = 1): \SchoolAid\Notifier\Contracts\Payload
{
    return PushBatchPayload::builder()
        ->schoolId(42)->studentId(456)->userId(12)
        ->title('t')->devices(['d'])
        ->notificationType('x')->itemId($itemId)
        ->build();
}

it('records sync and async publishes with passing results', function () {
    Notifier::fake();

    $result = Notifier::publish(fakePush());
    Notifier::publishAsync(fakePush(2));

    expect($result->allPublished())->toBeTrue()
        ->and(Notifier::published(PushBatchPayload::class))->toHaveCount(2);

    Notifier::assertPublished(PushBatchPayload::class);
    Notifier::assertPublishedCount(2);
    Notifier::assertPublishedCount(2, PushBatchPayload::class);
    Notifier::assertPublishedSync(PushBatchPayload::class);
    Notifier::assertPublishedAsync(PushBatchPayload::class);
});

it('supports payload inspection callbacks', function () {
    Notifier::fake();

    Notifier::publish(fakePush(789));

    Notifier::assertPublished(PushBatchPayload::class, function (PushBatchPayload $p) {
        return $p->toArray()['data']['item_id'] === '789';
    });
});

it('assertNothingPublished passes when quiet and fails when not', function () {
    Notifier::fake();

    Notifier::assertNothingPublished();

    Notifier::publish(fakePush());

    expect(fn () => Notifier::assertNothingPublished())->toThrow(AssertionFailedError::class);
});

it('fails assertPublished for a class that was never published', function () {
    Notifier::fake();

    Notifier::publish(fakePush());

    expect(fn () => Notifier::assertPublished(EmailBatchPayload::class))->toThrow(AssertionFailedError::class);
});

it('reports enabled and does not touch the queue', function () {
    Illuminate\Support\Facades\Queue::fake();
    Notifier::fake();

    Notifier::publishAsync(fakePush());

    expect(Notifier::isEnabled())->toBeTrue();
    Illuminate\Support\Facades\Queue::assertNothingPushed();
});
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `vendor/bin/pest tests/Feature/NotifierFakeTest.php`
Expected: FAIL — `Call to undefined method ...Notifier::fake()`.

- [ ] **Step 3: Implement `src/Testing/NotifierFake.php`**

```php
<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Testing;

use Closure;
use PHPUnit\Framework\Assert;
use SchoolAid\Notifier\Contracts\Payload;
use SchoolAid\Notifier\Results\MessageResult;
use SchoolAid\Notifier\Results\MessageStatus;
use SchoolAid\Notifier\Results\PublishResult;

final class NotifierFake
{
    /** @var list<array{payload: Payload, mode: string}> */
    private array $published = [];

    public function publish(Payload $payload): PublishResult
    {
        return $this->record([$payload], 'sync');
    }

    /** @param list<Payload> $payloads */
    public function publishBatch(array $payloads): PublishResult
    {
        return $this->record($payloads, 'sync');
    }

    /** @param Payload|list<Payload> $payloads */
    public function publishAsync(Payload|array $payloads, ?int $delaySeconds = null): void
    {
        $this->record(is_array($payloads) ? array_values($payloads) : [$payloads], 'async');
    }

    public function isEnabled(): bool
    {
        return true;
    }

    /** @return list<Payload> */
    public function published(?string $class = null): array
    {
        return array_values(array_map(
            static fn (array $r): Payload => $r['payload'],
            $this->recorded($class),
        ));
    }

    public function assertPublished(string $class, ?Closure $callback = null): void
    {
        $matching = $this->published($class);

        if ($callback !== null) {
            $matching = array_values(array_filter($matching, $callback));
        }

        Assert::assertNotEmpty(
            $matching,
            "Expected at least one published [{$class}] payload".($callback !== null ? ' matching the callback' : '').', none found.'
        );
    }

    public function assertPublishedCount(int $count, ?string $class = null): void
    {
        $actual = count($this->recorded($class));

        Assert::assertSame(
            $count,
            $actual,
            'Expected '.$count.' published payload(s)'.($class !== null ? " of [{$class}]" : '').", got {$actual}."
        );
    }

    public function assertNothingPublished(): void
    {
        Assert::assertEmpty(
            $this->published,
            'Expected no published payloads, got '.count($this->published).'.'
        );
    }

    public function assertPublishedSync(string $class): void
    {
        Assert::assertNotEmpty(
            $this->recorded($class, 'sync'),
            "Expected at least one payload of [{$class}] published via publish()/publishBatch(), none found."
        );
    }

    public function assertPublishedAsync(string $class): void
    {
        Assert::assertNotEmpty(
            $this->recorded($class, 'async'),
            "Expected at least one payload of [{$class}] published via publishAsync(), none found."
        );
    }

    /**
     * @param list<Payload> $payloads
     */
    private function record(array $payloads, string $mode): PublishResult
    {
        $results = [];

        foreach ($payloads as $payload) {
            $this->published[] = ['payload' => $payload, 'mode' => $mode];
            $results[] = new MessageResult($payload, 'fake', MessageStatus::Published, null);
        }

        return new PublishResult($results);
    }

    /** @return list<array{payload: Payload, mode: string}> */
    private function recorded(?string $class, ?string $mode = null): array
    {
        return array_values(array_filter(
            $this->published,
            static fn (array $r): bool => ($class === null || $r['payload'] instanceof $class)
                && ($mode === null || $r['mode'] === $mode),
        ));
    }
}
```

- [ ] **Step 4: Add `fake()` to the facade**

In `src/Facades/Notifier.php`, add the method and import `SchoolAid\Notifier\Testing\NotifierFake`:

```php
    public static function fake(): NotifierFake
    {
        static::swap($fake = new NotifierFake());

        return $fake;
    }
```

And extend the class docblock with:

```php
 * @method static array published(?string $class = null)
 * @method static void assertPublished(string $class, ?\Closure $callback = null)
 * @method static void assertPublishedCount(int $count, ?string $class = null)
 * @method static void assertNothingPublished()
 * @method static void assertPublishedSync(string $class)
 * @method static void assertPublishedAsync(string $class)
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `vendor/bin/pest tests/Feature/NotifierFakeTest.php` then `vendor/bin/pest`
Expected: PASS (5 tests; full suite green).

- [ ] **Step 6: Commit**

```bash
git add src/Testing src/Facades/Notifier.php tests/Feature/NotifierFakeTest.php
git commit -m "feat: NotifierFake with published assertions

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

### Task 14: CI, formatting, changelog, README status

**Files:**
- Create: `.github/workflows/tests.yml`, `CHANGELOG.md`
- Modify: `README.md` (status note)

**Interfaces:**
- Consumes: the whole package.
- Produces: green CI on PHP 8.2/8.3/8.4 × Laravel 11/12; Pint-clean codebase.

- [ ] **Step 1: Run Pint over the codebase and fix drift**

Run: `vendor/bin/pint`
Expected: `PASS` (or a list of fixed files — re-run `vendor/bin/pest` afterwards to confirm nothing broke).

- [ ] **Step 2: Create `.github/workflows/tests.yml`**

```yaml
name: tests

on:
  push:
    branches: [main]
  pull_request:

jobs:
  tests:
    runs-on: ubuntu-latest
    strategy:
      fail-fast: false
      matrix:
        php: ['8.2', '8.3', '8.4']
        laravel: ['11.*', '12.*']
    name: PHP ${{ matrix.php }} / Laravel ${{ matrix.laravel }}
    steps:
      - uses: actions/checkout@v4

      - uses: shivammathur/setup-php@v2
        with:
          php-version: ${{ matrix.php }}
          coverage: none

      - run: composer require "laravel/framework:${{ matrix.laravel }}" --no-update --no-interaction
      - run: composer update --prefer-dist --no-interaction

      - run: vendor/bin/pest
      - run: vendor/bin/pint --test
```

- [ ] **Step 3: Create `CHANGELOG.md`**

```markdown
# Changelog

## [Unreleased]

### Added
- Initial implementation: `NoteCreatedPayload`, `PushBatchPayload`, `EmailBatchPayload` with validating builders.
- `NotifierManager` with `publish` / `publishBatch` / `publishAsync` and `PublishResult` outcomes.
- Lazy-connect `RdKafkaProducer`, `NullProducer` for disabled mode.
- Audit logging via `DeliveryLogStore` (Eloquent default, publishable `notification_logs` migration).
- `Notifier::fake()` testing helpers.
- Contract tests against JSON Schemas vendored from `schoolaid-notifications` (2026-07-13 sync; `note_id` locally patched to optional — see docs/contracts).
```

- [ ] **Step 4: Update the status note in `README.md`**

Replace:

```
> **Status: design phase.** No code exists yet. The `docs/` folder is the implementation spec — start at [docs/README.md](docs/README.md).
```

with:

```
> **Status: implemented (pre-release).** `docs/` remains the normative spec; code and contract tests are the source of truth where they overlap.
```

- [ ] **Step 5: Run the full suite one final time**

Run: `vendor/bin/pest && vendor/bin/pint --test`
Expected: all tests PASS, Pint clean.

- [ ] **Step 6: Commit**

```bash
git add .github CHANGELOG.md README.md
git commit -m "chore: CI workflow, changelog and README status

Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>"
```

---

## Out of scope for this plan

- Publishing the GitHub repo / tagging `0.1.0` (release is `release.sh`-style, owner's call — see nadota).
- The Go repo doc/schema reconciliation (open points in `docs/contracts/` — separate PR in `schoolaid-notifications`).
- schoolaid-admin migration (its own plan later, from `docs/migration/schoolaid-admin.md`).



