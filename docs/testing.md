# Testing Strategy

Two audiences: the package's own test suite, and the apps that consume it (`Notifier::fake()`).

## Package test suite

Tooling mirrors nadota: `orchestra/testbench` + Pest, `pestphp/pest-plugin-laravel`. `ext-rdkafka` is **not** required to run the suite — `RdKafkaProducer` unit tests are skipped (`extension_loaded('rdkafka')` guard) and everything else uses the contracts.

### 1. Contract tests (the reason this package exists)

For every payload class, build a representative payload through the **public builder API** and validate `json_encode($payload->toArray())` against the vendored JSON Schema in `resources/schemas/` using `opis/json-schema` (dev dependency only — runtime validation stays hand-written in builders, no runtime schema dependency).

- Cover each canonical example from the Go repo (`push-and-email`, `push-only`, `email-only`, plus one direct push and one direct email case) by rebuilding it via builders and asserting schema validity **and** field-level equality where deterministic (auto-generated `event_id`/`timestamp` injected explicitly in tests).
- Pin `contractVersion()` — a schema re-vendor that changes required fields must fail a test until the version/policy decision is made explicit.
- The two locally patched divergences (`note_id` optional in push/email batch — see the contract docs' open points) get their own tests asserting the payload omits `note_id` when null and the patched schema accepts it.

### 2. Builder validation tests

Pest datasets per builder covering: each missing required field, empty `channels`, channel without recipients, invalid email, empty `devices`, non-string-castable `data` values, etc. Assert `InvalidPayloadException::errors()` contains **all** expected violations at once (accumulation, not fail-on-first).

### 3. Manager tests

In-memory fakes of `KafkaProducer` + `DeliveryLogStore` asserting:

- topic resolution from config (including `LogicException` on unknown key)
- one `produce()` per payload + exactly one `flush()` per dispatch
- failure isolation (payload 2 fails → 1 and 3 still publish; result reflects order)
- disabled producer → all `skipped`, `DeliveryLogStore` still called
- log entries carry exact produced JSON and correct statuses

### 4. Job tests

`Queue::fake()` assertions for `publishAsync` (queue name, delay, tries from config); handle() delegates to the same dispatch path; payload survives serialize/unserialize.

## App-facing: `Testing\NotifierFake`

`Notifier::fake()` swaps the manager singleton for a fake that records instead of producing. API modeled on Laravel's `Bus::fake()`/`Notification::fake()`:

```php
Notifier::fake();                                        // returns the NotifierFake instance

// assertions
Notifier::assertPublished(NoteCreatedPayload::class);
Notifier::assertPublished(NoteCreatedPayload::class, fn (NoteCreatedPayload $p) =>
    $p->toArray()['note']['note_id'] === 123);
Notifier::assertPublishedCount(3);                       // across all classes
Notifier::assertPublishedCount(3, PushBatchPayload::class);
Notifier::assertNothingPublished();
Notifier::assertPublishedSync(PushBatchPayload::class);  // came via publish()/publishBatch()
Notifier::assertPublishedAsync(NoteCreatedPayload::class); // came via publishAsync()

// inspection
Notifier::published(PushBatchPayload::class);            // list of recorded payloads
```

Fake behavior details:

- `publish`/`publishBatch` return a `PublishResult` with every message `Published` (so app code branching on results works in tests).
- `publishAsync` records immediately (no queue interaction) tagged as async.
- `isEnabled()` returns `true` on the fake — faking means "pretend infrastructure works".
- Payloads are still **fully validated** by their builders before reaching the fake; `fake()` never relaxes the contract.
- `Notifier::fake()` swaps the `'schoolaid.notifier'` container binding, which `NotifierManager::class` aliases — so `app(NotifierManager::class)` returns the fake, which does NOT share a type with the manager. Code exercised under a fake must go through the `Notifier` facade (or resolve `'schoolaid.notifier'`), never constructor-inject the concrete `NotifierManager`; and pair `Notifier::fake()` with `Queue::fake()` when queued jobs may run synchronously.

## What the package does NOT test

- Real Kafka round-trips (no testcontainers). The Go repo's own suite covers consumption; the shared JSON Schemas are the integration boundary.
- Delivery (FCM/SMTP) — consumer's job.
