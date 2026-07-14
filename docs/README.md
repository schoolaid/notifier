# schoolaid/notifier — Documentation Map

This folder is the **implementation spec** for the package. The package does not exist yet; agents implement from these docs. Read this page first, then only the docs your task needs.

## Reading guide by task

| Your task | Read |
|---|---|
| Understand the big picture | [architecture.md](architecture.md) |
| Implement payload DTOs / builders | [api/payloads.md](api/payloads.md) + the relevant [contracts/](contracts/README.md) doc |
| Implement the manager / facade / job | [api/notifier.md](api/notifier.md) |
| Implement the Kafka producer | [kafka.md](kafka.md) |
| Implement audit logging | [logging.md](logging.md) |
| Implement `config/notifier.php` | [configuration.md](configuration.md) |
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

- These docs are a **spec**, so unlike schoolaid-admin's docs (which point at code as the source of truth), field tables and signatures here are normative — implement exactly what is written. Once code exists, code + contract tests become the source of truth and these docs should be trimmed to pointers where they would otherwise drift.
- Open questions are marked **"Open point"** with the concrete step needed to close them. Do not silently resolve one — surface it in your PR.
- Wire-format field names are `snake_case`; PHP API names are `camelCase`.
