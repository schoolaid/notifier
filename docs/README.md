# schoolaid/notifier — Documentation Map

This folder is the **normative documentation** for the package. The package is implemented; agents extend and maintain it from these docs. Read this page first, then only the docs your task needs.

## Reading guide by task

| Your task | Read |
|---|---|
| Understand the big picture | [architecture.md](architecture.md) |
| Extend payload DTOs / builders | [api/payloads.md](api/payloads.md) + the relevant [contracts/](contracts/README.md) doc |
| Extend the manager / facade / job | [api/notifier.md](api/notifier.md) |
| Extend the Kafka producer | [kafka.md](kafka.md) |
| Extend audit logging | [logging.md](logging.md) |
| Change `config/notifier.php` | [configuration.md](configuration.md) |
| Write tests / `Notifier::fake()` | [testing.md](testing.md) |
| Migrate schoolaid-admin | [migration/schoolaid-admin.md](migration/schoolaid-admin.md) |

## Documents

| Doc | One-liner |
|---|---|
| [architecture.md](architecture.md) | Components, boundaries, data flow, error philosophy |
| [contracts/README.md](contracts/README.md) | Contract catalog, canonical-source policy, versioning |
| [contracts/note-created.md](contracts/note-created.md) | Producer contract for `notifications.note.created` (+ `.priority`) |
| [contracts/push-batch.md](contracts/push-batch.md) | Producer contract for direct `notifications.push.batch` |
| [contracts/email-batch.md](contracts/email-batch.md) | Producer contract for direct `notifications.email.batch` |
| [api/payloads.md](api/payloads.md) | DTO + builder API spec (classes, methods, validation rules) |
| [api/notifier.md](api/notifier.md) | `NotifierManager`, facade, publish paths, results, queued job |
| [configuration.md](configuration.md) | Full `config/notifier.php` reference and env vars |
| [kafka.md](kafka.md) | `KafkaProducer` contract, rdkafka implementation, tuning, metrics |
| [logging.md](logging.md) | Audit log: `DeliveryLogStore` contract, default table, migration |
| [testing.md](testing.md) | Package test strategy, contract tests, `Notifier::fake()` |
| [migration/schoolaid-admin.md](migration/schoolaid-admin.md) | Class-by-class mapping from admin's current system to this package |
| [superpowers/specs/](superpowers/specs/) | Approved design docs (history of decisions) |

## Related repositories

| Repo | Role | Key docs |
|---|---|---|
| `schoolaid-notifications` (Go) | Consumer of everything this package produces. **Canonical owner of the wire schemas.** | `docs/contracts/` (JSON Schemas + per-topic READMEs) |
| `schoolaid-admin` (Laravel) | Current bespoke implementation; future consumer of this package | `docs/code/notifications/` |
| `nadota` (Laravel package) | Style/tooling reference: composer layout, testbench + Pest, service provider conventions | repo root |
| `marketaid` (Laravel) | Greenfield consumer of this package (same Kafka cluster, same Go service) | — |

## Doc conventions

- Code + contract tests are the source of truth where they overlap with these docs. What these docs carry beyond that: design rationale (why a rule exists) and producer-side rules the code itself can't express (e.g. conventions callers must follow that aren't enforceable by a type system). When a doc and the code disagree, fix whichever is wrong — don't let them drift apart.
- Open questions are marked **"Open point"** with the concrete step needed to close them. Do not silently resolve one — surface it in your PR.
- Wire-format field names are `snake_case`; PHP API names are `camelCase`.
