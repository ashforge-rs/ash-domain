# Quickstart

This guide builds a small todo service in seven steps: a resource, CRUD, filtering,
behaviour, authorization, multitenancy, and a real database. Every code block is
taken from [`tests/quickstart.rs`](tests/quickstart.rs), which CI compiles and runs,
so the code here works as written.

## 0. Install

```sh
cargo add ash-domain
cargo add tokio --features macros,rt-multi-thread
```

## 1. Declare a resource

A resource is a plain struct. `#[derive(Resource)]` turns each field into an
attribute and gives the resource the default `create` / `read` / `update` /
`destroy` actions.

```rust
use ash_domain::Resource;

#[derive(Resource, Default, Debug)]
#[resource(name = "todo")]
struct Todo {
    #[attribute(primary_key)]
    id: String,
    title: String,
    owner: String,
    #[attribute(default = false)]
    done: bool,
    #[attribute(default = 0)]
    priority: i64,
}
```

- The primary key is generated on create when you leave it empty.
- `default = …` fills a field the caller didn't supply.

## 2. Build a domain and run actions

A `Domain` holds your resources and runs actions. A `Context` is one unit of work:
it carries the data layer, and later the actor and tenant. Here the data layer is
the built-in in-memory one.

```rust
use std::sync::Arc;
use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{Context, Domain, record};

let domain = Domain::builder().register::<Todo>().permissive().build();
let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));

let todo = domain
    .create::<Todo>(&mut ctx, record! { title: "buy milk", owner: "ada" })
    .await?;
assert!(!todo.id.is_empty()); // a primary key was generated
assert!(!todo.done); // the default applied

let fetched = domain.read::<Todo>(&ctx).get(todo.id.clone()).await?;

let todo = domain
    .update::<Todo>(&mut ctx, todo.id, record! { priority: 2 })
    .await?;

domain.destroy::<Todo>(&mut ctx, todo.id).await?;
```

- `create`, `update` and `destroy` take and return your struct; `record! { … }`
  builds a partial set of fields.
- `.permissive()` turns authorization off for now. Without it every action is
  forbidden: authorization is default-deny (step 5).

## 3. Filter, sort, and page

`domain.read::<R>(&ctx)` starts a read; chain what you need and `.await` it.
`filter!` and `field!` are checked against the struct at compile time, so a
misspelled field or a mismatched type is a compile error.

```rust
use ash_domain::{field, filter};

let urgent: Vec<Todo> = domain
    .read::<Todo>(&ctx)
    .filter(filter!(Todo: !done && priority >= 3))
    .sort_desc(field!(Todo: priority))
    .await?;

// Keyset pagination: pass the cursor of one page to get the next.
let page = domain
    .read::<Todo>(&ctx)
    .sort_asc(field!(Todo: title))
    .limit(2)
    .page()
    .await?;
let next = domain
    .read::<Todo>(&ctx)
    .sort_asc(field!(Todo: title))
    .limit(2)
    .after(page.cursor().cloned().expect("more rows"))
    .page()
    .await?;
```

- `filter!` understands `== != < <= > >=`, a bare boolean field, `.is_in(…)`,
  `.is_null()`, `&&`, `||` and `!`.
- For relationships, or a resource without a struct, build a `Filter` directly:
  `Filter::eq("owner", "ada")`, `Filter::related("tags", …)`.
- Every read is bounded. A read with no `limit` that would return more than
  10,000 rows is refused rather than silently truncated.

## 4. Add behaviour to actions

Actions run a pipeline. Attach steps with `#[action(…)]`, and write each step as
a plain function:

```rust
use ash_domain::action::Changeset;
use ash_domain::{Error, Result, Value};

#[derive(Resource, Default, Debug)]
#[resource(name = "todo")]
#[action(create, name = "create", validate = has_title)]
#[action(update, name = "complete", change = mark_done)]
struct Todo { /* as above */ }

#[ash_domain::validation]
async fn has_title(cs: &Changeset) -> Result<()> {
    match cs.attribute("title").and_then(Value::as_str) {
        Some(t) if !t.trim().is_empty() => Ok(()),
        _ => Err(Error::invalid_field("title", "a todo needs a title")),
    }
}

#[ash_domain::change]
async fn mark_done(cs: &mut Changeset) -> Result<()> {
    cs.set_attribute("done", true);
    Ok(())
}
```

- `#[action(create, name = "create", …)]` replaces the default create action, so
  every create is validated.
- `#[action(update, name = "complete", …)]` adds a new action. Run a custom
  action by name:

```rust
use ash_domain::ActionInput;

let done: Todo = domain
    .run::<Todo>(&mut ctx, "complete", ActionInput::update(todo.id, record! {}))
    .await?
    .into_data()?;
assert!(done.done);
```

- **Step kinds:** `change` and `validate` run on `create` and `update`; `prepare`
  runs on `read`; `handler` is the body of a `generic` action. Putting a step on a
  kind that never runs it is a compile error.
- **Other function attributes:** `#[ash_domain::preparation]`, `#[policy]`,
  `#[handler]` and `#[computer]` work the same way.

## 5. Authorization

Every action is authorized first, before validation or storage. Authorization is
**default-deny**: an action is forbidden unless some policy allows it.

A policy is one function from a request to a decision:

```rust
use ash_domain::{ActionKind, Decision, PolicyCheck, PolicyRequest};

/// Anyone may read and create; only the owner may change or delete a todo.
#[ash_domain::policy]
fn owner_writes(req: &PolicyRequest) -> Decision {
    if req.check != PolicyCheck::Operation {
        return Decision::NotApplicable;
    }
    if !matches!(req.kind, ActionKind::Update | ActionKind::Destroy) {
        return Decision::Allow;
    }
    let actor = req.actor.and_then(|a| a.get("id"));
    let owner = req.original().and_then(|row| row.get("owner"));
    match (actor, owner) {
        (Some(a), Some(o)) if a == o => Decision::Allow,
        _ => Decision::Forbid("only the owner may change this todo".into()),
    }
}
```

Register policies at a scope (the whole domain, a resource, an action, or an
attribute), and set the actor on each request's context:

```rust
use ash_domain::{PolicySet, ScopedPolicy};

let policies =
    PolicySet::new().with(ScopedPolicy::resource("todo", "owner-writes", Arc::new(owner_writes)));
let domain = Domain::builder().register::<Todo>().policies(policies).build();

// The actor is whatever record your auth layer produces.
let mut ada = Context::new(layer.clone()).with_actor(record! { id: "ada" });
let mut bo = Context::new(layer.clone()).with_actor(record! { id: "bo" });

let todo = domain
    .create::<Todo>(&mut ada, record! { title: "ship", owner: "ada" })
    .await?;
assert!(domain.destroy::<Todo>(&mut bo, todo.id.clone()).await.is_err()); // Forbidden
domain.destroy::<Todo>(&mut ada, todo.id).await?;
```

`Admit` and `Deny` cover the simple cases:

```rust
use ash_domain::{Admit, Deny};

let policies = PolicySet::new()
    .with(ScopedPolicy::resource("todo", "admit", Arc::new(Admit)))
    .with(ScopedPolicy::action(
        "todo",
        "destroy",
        "no-deletes",
        Arc::new(Deny("todos are forever".into())),
    ));
```

- **Combining:** any `Forbid` wins; otherwise at least one `Allow` is needed.
- **Field policies:** a policy scoped to an attribute decides who may *see* it
  (forbidden fields read back as `null`) and who may *set* it (a forbidden field
  fails the write).
- **Dry runs:** `domain.explain_write` and `domain.explain_read` show which policy
  would decide, without running anything.

## 6. Multitenancy

Name a tenant attribute, and every action runs inside the context's tenant:

```rust
#[derive(Resource, Default, Debug)]
#[resource(name = "note", tenant = "org_id")]
struct Note {
    #[attribute(primary_key)]
    id: String,
    org_id: String,
    body: String,
}

let mut acme = Context::new(layer.clone()).with_tenant("acme");
let globex = Context::new(layer.clone()).with_tenant("globex");

domain.create::<Note>(&mut acme, record! { body: "acme only" }).await?;
assert_eq!(domain.read::<Note>(&acme).await?.len(), 1);
assert_eq!(domain.read::<Note>(&globex).await?.len(), 0);
```

- Writes are stamped with the tenant, and reads, updates and destroys only see
  that tenant's rows. Relationship loads and aggregates are scoped the same way.
- A tenant-scoped action with no tenant on the context fails with
  `MissingTenant`.
- A read across tenants must opt in with `ctx.allow_cross_tenant()`.

## 7. Use a real database

Storage is a trait. Implement `DataLayer` for your database: `create`, `read`,
`get`, `update`, `destroy`.

```rust
use ash_domain::{DataLayer, Query, Record, Result, Value, async_trait};

struct MyStore { /* a connection pool, … */ }

#[async_trait]
impl DataLayer for MyStore {
    async fn create(&self, resource: &str, pk: &str, record: Record) -> Result<Record> { todo!() }
    async fn read(&self, query: &Query) -> Result<Vec<Record>> { todo!() }
    async fn get(&self, resource: &str, pk: &str, id: &Value) -> Result<Option<Record>> { todo!() }
    async fn update(&self, resource: &str, pk: &str, id: &Value, changes: &Record) -> Result<Record> { todo!() }
    async fn destroy(&self, resource: &str, pk: &str, id: &Value) -> Result<()> { todo!() }
}

let ctx = Context::new(Arc::new(MyStore { /* … */ }));
```

- **The contract for `read`:** apply `query.filter`, then `query.sort` and
  `query.after`, then `query.offset`, then `query.limit`.
- **Tenant isolation depends on the filter.** The domain puts the tenant
  condition in the filter, and fails any read that returns another tenant's
  rows, so a layer must apply it.
- **Unsupported parts:** a layer that can't execute part of a query returns
  `Error::Unsupported`.
- **A SQL layer** translates the filter into a `WHERE` clause with bound
  parameters. [`examples/todo_sqlite.rs`](examples/todo_sqlite.rs) is a whole
  SQLite layer, including paging, batches and conditional writes, tested with
  the conformance kit.
- **A store with no query language** can apply the filter row by row with
  `Filter::matches`, as the built-in in-memory layer does.
- **Check your layer** with the conformance kit in a test:

```rust
use ash_domain::datalayer::conformance::Conformance;

let report = Conformance::new("scratch", "id").check(&my_store).await;
assert!(report.is_conformant(), "{report}");
```

## Where next

- [`ARCHITECTURE.md`](ARCHITECTURE.md): how the pipeline runs, the layer
  contracts, and why the defaults are what they are.
- [`examples/`](examples): the todo app (`todo`), a SQLite layer (`todo_sqlite`),
  an HTTP service and command line on PostgreSQL or SQLite with an outbox
  ([`petstore`](examples/petstore)),
  and the testing sandbox (`sandbox_side_effect`, `sandbox_outbox`).
- **Optional features:**
  - transactions (`Store::begin`)
  - the transactional outbox (`EventStager`)
  - relationships and aggregates (`#[relationship]`, `#[aggregate]`)
  - optimistic concurrency (`#[attribute(version)]`)
  - the sandbox test harness (`sandbox` feature)
  - tracing (`trace` feature)
