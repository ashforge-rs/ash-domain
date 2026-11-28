# ash-domain

[![crates.io](https://img.shields.io/crates/v/ash-domain.svg)](https://crates.io/crates/ash-domain)
[![docs.rs](https://docs.rs/ash-domain/badge.svg)](https://docs.rs/ash-domain)
[![CI](https://github.com/ashforge-rs/ash-domain/actions/workflows/ci.yml/badge.svg)](https://github.com/ashforge-rs/ash-domain/actions/workflows/ci.yml)

**Model your domain, derive the rest.**

`ash-domain` is the core of a Rust application, built around **resources**.
Declare a resource once, as a struct, together with its actions, validations
and access rules. `ash-domain` then runs every create, read, update and delete
through the same pipeline: authorization first, then your behaviour, then
storage.

Storage, authorization, events, time and ids are all traits you can replace.
The crate ships an in-memory store, a system clock and a UUID generator, so it
runs out of the box; you plug in your database by implementing one trait.

> **Disclaimer:** this repository contains AI-generated code.

```sh
cargo add ash-domain
```

```rust
use std::sync::Arc;

use ash_domain::action::Changeset;
use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{Context, Domain, Error, Resource, Result, Value, filter, record};

#[derive(Resource, Default, Debug)]
#[action(create, name = "create", validate = has_title)]
struct Todo {
    #[attribute(primary_key)]
    id: String,
    title: String,
    #[attribute(default = false)]
    done: bool,
}

#[ash_domain::validation]
async fn has_title(cs: &Changeset) -> Result<()> {
    match cs.attribute("title").and_then(Value::as_str) {
        Some(t) if !t.trim().is_empty() => Ok(()),
        _ => Err(Error::invalid_field("title", "a todo needs a title")),
    }
}

async fn run() -> Result<()> {
    // Authorization is default-deny; `permissive()` opts out for this example.
    let domain = Domain::builder().register::<Todo>().permissive().build();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));

    domain
        .create::<Todo>(&mut ctx, record! { title: "buy milk" })
        .await?;
    let open: Vec<Todo> = domain
        .read::<Todo>(&ctx)
        .filter(filter!(Todo: !done))
        .await?;

    println!("{} open todo(s)", open.len());
    Ok(())
}
```

**Next:** [QUICKSTART.md](QUICKSTART.md) builds a complete service step by step:
CRUD, filtering, behaviour, authorization, multitenancy, and a real database.
[ARCHITECTURE.md](ARCHITECTURE.md) explains how the pipeline works.

## What you get

| | |
|---|---|
| **Resources** | a struct with `#[derive(Resource)]`: attributes, relationships, aggregates, computed fields, embedded values |
| **Actions** | `create` / `read` / `update` / `destroy` out of the box, plus your own; run with `domain.create::<R>(…)`, `domain.read::<R>(…)`, or `domain.run::<R>("name", …)` |
| **Behaviour** | validations, changes, read preparations and generic handlers, written as plain functions and attached with `#[action(…)]` |
| **Queries** | `filter!(Todo: !done && priority >= 3)`, checked at compile time; sorting, keyset and offset paging, relationship loads |
| **Authorization** | default-deny policies at domain, resource, action or attribute scope; field-level redaction; dry runs with `explain_*` |
| **Multitenancy** | rows stamped and scoped per tenant, including relationship loads and aggregates; cross-tenant reads are opt-in |
| **Integrity** | optimistic concurrency (`#[attribute(version)]`), transactions, a transactional outbox, bounded batch writes |
| **Tooling** | schema export (including JSON Schema), metrics, `tracing` spans, and a deterministic sandbox for testing side effects |

## Defaults that fail safe

- **Authorization runs first and denies by default.** An action is forbidden
  unless a policy allows it, before any validation, hook or storage access.
  Running open takes an explicit `.permissive()`.
- **Nothing degrades silently.** A read with no limit that would return more
  than the row ceiling is refused, not truncated. A data layer that returns too
  many rows, or rows from another tenant, fails the read.
- **Mistakes surface early.** Misspelled fields in `filter!`, steps attached to
  actions that never run them, and inconsistent relationships fail at compile
  time or when the domain is built, not on some later request.

## Extension points

Each is a trait you implement on your own type.

| Trait | What it is | Shipped |
|---|---|---|
| `DataLayer` | storage: CRUD over records, applying the query's filter, order and bounds | in-memory |
| `Store` | the context's backend; optionally opens a `Transaction` | any `Arc<impl DataLayer>` |
| `Policy` | one `authorize(&PolicyRequest) -> Decision` method | `Admit`, `Deny` |
| `Change` / `Validation` / `Preparation` / `GenericHandler` | pipeline steps (or write them with `#[ash_domain::change]` and friends) | — |
| `Extension` | hooks around every action, installed by the deployment | fsm, audit, lock (opt-in) |
| `EventHandler` / `EventStager` | what a committed action becomes; the transactional outbox | — |
| `Clock` / `IdGenerator` | time and identity | system clock, UUIDv4 |
| `Metrics` | one sample per action | — |
| `TypedQuery` | a read that returns a shape of your own | — |

Writing a `DataLayer`? `datalayer::conformance` checks it against the contract:
filters, bounds, ordering, batch writes, and (through `check_store`) commit and
rollback.

## Cargo features

The core links no `ash-*` code. Every shipped extension is opt-in.

| Feature | Default | What it adds |
|---|---|---|
| `derive` | **on** | `#[derive(Resource)]` and friends, from `ash-domain-macros` |
| `fsm` | off | the `ash-fsm` state-machine guard extension |
| `audit` | off | the `ash-log` tamper-evident audit extension |
| `lock` | off | the `ash-lock` single-writer extension |
| `hlc` | off | the `ash-time` Hybrid Logical Clock |
| `extensions` | off | `fsm` + `audit` + `lock` |
| `trace` | off | `tracing` spans and per-stage events |
| `sandbox` | off | the deterministic side-effect harness for tests |
| `flare` | off | the `ash-flare` supervisor adapter |

## Building

The optional `ash-*` integrations come from crates.io, so plain `cargo build`
works on a fresh checkout. The `Makefile` has shortcuts:

```sh
make build       # cargo build
make test        # unit, integration, and doc tests
make test-all    # …with every feature enabled
make clippy      # warnings as errors
```

Doctests are load-bearing — public items carry runnable examples that double
as smoke tests.

## Minimum supported Rust version

Rust 1.88 or later.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). To report a security issue, see
[SECURITY.md](SECURITY.md).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.
