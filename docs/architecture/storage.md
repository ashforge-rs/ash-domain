# Storage

**In short:** storage is the `DataLayer` trait — create, read, get, update,
destroy. Implement it for your database and the whole domain runs on it. The
core ships an in-memory layer for tests and small apps.

## The `DataLayer` contract

```rust
#[async_trait]
impl DataLayer for MyStore {
    async fn create(&self, resource: &str, pk: &str, record: Record) -> Result<Record> { … }
    async fn read(&self, query: &Query) -> Result<Vec<Record>> { … }
    async fn get(&self, resource: &str, pk: &str, id: &Value) -> Result<Option<Record>> { … }
    async fn update(&self, resource: &str, pk: &str, id: &Value, changes: &Record) -> Result<Record> { … }
    async fn destroy(&self, resource: &str, pk: &str, id: &Value) -> Result<()> { … }
}
```

`read` must apply the whole query, in this order:

1. `query.filter`: return only matching rows, with the semantics in
   [Reads](reads.md). The tenant condition is in here, so skipping it leaks
   data (and the domain will fail the read when it notices).
2. `query.sort` and `query.after`: order the rows, and start after the cursor.
   Nulls come first ascending and last descending (PostgreSQL needs `NULLS
   FIRST` / `NULLS LAST`), and a cursor may hold one. The primary key is
   always the last sort key, so there are no ties.
3. `query.offset`: skip that many rows.
4. `query.limit`: return at most that many.

Ignore `query.params`; it is for the action's own steps.

**If a layer can't do something, it says so.** It returns
`Error::Unsupported` rather than ignoring part of the query and returning
different rows.

**Optional methods**, each with a default:

| Method | Default |
|---|---|
| `create_many` | loops over `create` |
| `update_versioned` | `Unsupported` (see below) |
| `aggregate` | declines, and the domain computes the aggregate itself |

### Two ways to apply a filter

- **A SQL layer** translates the filter into a `WHERE` clause with bound
  parameters. [`examples/todo_sqlite.rs`](../../examples/todo_sqlite.rs) is a
  complete one, tested with the conformance kit below.
  [`examples/petstore/db`](../../examples/petstore/db) is one for PostgreSQL
  and SQLite, with transactions.
- **A store with no query language** checks each row with
  `Filter::matches(&row)`. That is all the in-memory layer does.

### Check your layer

The conformance kit runs the contract against your implementation:

```rust
let report = Conformance::new("scratch", "id").check(&my_store).await;
assert!(report.is_conformant(), "{report}");
```

It covers filters, limits, sorting, paging, batches and conditional writes, and
(`check_store`) transactions. Give it an empty scratch table with a string
primary key, one string column (`label`), and, if your layer has a fixed
schema, an integer column `__ash_conf_version` with a default, which the
conditional-write check writes.

## Store and transactions

A `Context` holds a backend. For storage, that backend must be a `Store`, which
hands the domain its `DataLayer`. Any `Arc` of a data layer is already a
`Store`, so `Context::new(Arc::new(my_layer))` works with no wrapper.

A `Store` may also offer transactions by implementing `begin`, which returns a
`Transaction`: a `DataLayer` view whose writes become durable on `commit`. When
a store offers one, a write runs like this:

```
authorize → before_action → validate
  → begin
  → store the row
  → after_action
  → stage events (the outbox)
  → commit                ← the row becomes durable here
  → event handlers
```

So if `after_action` or staging fails, the row is rolled back. A store without
transactions (the default) writes immediately, so a later failure returns an
error for a row that already exists.

**Event handlers always run after the commit.** Rolling a write back because a
webhook failed would be worse than delivering late. For delivery that can't be
lost, use the outbox.

## The outbox

An `EventStager` runs inside the write's transaction, just before the commit,
and gets that transaction as a `DataLayer`. It writes an "outbox" row in the
same transaction as the change:

- the change and its outbox row commit together, or not at all;
- if staging fails, the whole write is rolled back;
- your own relay process publishes from the outbox table later.

Register one with `DomainBuilder::event_stager`. A domain with a stager
**refuses to write** through a store that has no transactions
(`Unsupported`), rather than quietly giving up the guarantee. A batch stages one
event per row, in one transaction.

The core provides only the transaction and the event. The outbox table, the
relay and retries are yours. See [`examples/sandbox_outbox.rs`](../../examples/sandbox_outbox.rs),
and [`examples/petstore`](../../examples/petstore) for an `events` table in
PostgreSQL or SQLite.

## Optimistic concurrency

Two people edit the same row; the second save silently overwrites the first.
To prevent that, give the resource a version attribute:

```rust
#[attribute(version)]
rev: i64,
```

- **Every update must send the version it read.** The domain sets the next
  version itself.
- **The store compares and writes in one atomic step**
  (`DataLayer::update_versioned`).
- **A stale version fails with `Error::Conflict`.** The caller can reload and
  retry; the core has no automatic retry.

A layer that can't do a conditional write leaves `update_versioned` at its
default, `Unsupported`. A versioned resource on that layer then fails loudly
instead of losing updates.

## Not included

- **Schema migrations.** Mapping resources to tables, and changing them over
  time, is the data layer's job.
- **A transaction engine.** No connection pool, two-phase commit or distributed
  transactions. The domain only uses the atomicity your store provides.
