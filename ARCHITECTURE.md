# Architecture

> New to `ash-domain`? Start with [QUICKSTART.md](QUICKSTART.md); this document
> explains how the pieces work and why the defaults are what they are.

`ash-domain` is a resource-oriented domain framework. You declare **resources**
(typed attributes + actions), register them in a **`Domain`**, and run actions
through a per-request **`Context`**. Everything else — storage, authorization,
side effects, time, id generation — is an object-safe, `Send + Sync`
**trait** you can implement yourself. The core defines *what* each thing is and
*how* it's requested; it ships almost no engine (one in-memory data layer, a
system clock, a UUID generator). You extend the framework by implementing a
trait on your own type.

- **Data flows as dynamic `Record`s** inside the pipeline, so the core, data
  layers, and every extension operate on any resource without knowing its Rust
  type. Your code sees typed structs at the edges: `domain.create::<Todo>(…)`
  takes and returns a `Todo`.
- **Resources are types, not values** — a resource's schema is associated
  `const`s and functions; you never instantiate one.
- **`Send + Sync` throughout** — every extension trait requires it and `Domain` holds
  only `Arc` fields, so a `Domain` is `Send + Sync + Clone`: build on one thread,
  run on another, or clone across a thread pool.
- **Fail-closed by default** — authorization runs before anything observable on
  every path and is **default-deny with admit-on-affirmative** (an operation is
  forbidden unless some matching policy affirmatively allows it, and any matching
  policy may veto; running open takes an explicit `PolicySet::permissive()`), and
  the configuration is validated when the domain is built. Reads carry a typed `Filter` whose
  meaning the core defines, so every data layer returns the same rows for the
  same read, and a layer that cannot execute part of one says so
  (`Error::Unsupported`) instead of degrading silently.

**Writes come in one row at a time or in a bounded batch.** `ActionInput::Batch`
runs the *whole* per-row pipeline for every row — staging, the operation gate,
the field-level write gate, `before_action`, validations — and only then hands
the rows to `DataLayer::create_many` in one call (whose default implementation
loops, so every existing layer already satisfies it). The two passes are
deliberately separate: nothing reaches the layer until every row has been
authorized, so one denied row persists none of the batch. Batch size is bounded
by `DomainBuilder::max_batch` (`DEFAULT_MAX_BATCH` = 1,000), checked before a
single row is staged.

**Transactions are optional.** A `Store` may implement
[`Store::begin`](src/context.rs) to hand the executor a
[`Transaction`](src/datalayer.rs) (itself a `DataLayer`); the CRUD write pipeline
then persists and runs `after_action` **inside** it and commits after — so a
failure before the commit rolls the write back. A store that declines (the
default) keeps the immediate-commit path. **Event delivery stays post-commit and best-effort by
default** — so the "an `Err` can be returned on a committed row" contract narrows
to just the event tail. See `docs/transactions.md`.

**That last gap closes with the outbox.** `EventStager::stage` is handed
each event *before* the commit, together with the transaction's own `DataLayer`
view, so a handler can write an outbox row in the same transaction as the write
it announces: the row and its event commit together, and a staging failure rolls
the write back. The core still ships no outbox table, no relay and no delivery
machinery — it only offers the transaction it already had; publishing from the
outbox is the consumer's process. Registering an `EventStager`
(`DomainBuilder::event_stager`) declares the dependency, and a store that offers
no transaction makes the write fail loudly (`Unsupported`) rather than silently
downgrade the guarantee.

**Out of scope (by design).** The core has no **schema migration** engine: a
resource's attributes are runtime metadata, and mapping or evolving them against a
storage schema is the `DataLayer` implementor's concern, not the core's. It also
ships no transaction *runtime* (no 2PC, no distributed coordination, no outbox) —
the transaction support above only *uses* whatever atomicity a `Store` provides.

---

## Reads are a filter the core defines

A read is a `Query`: the resource, a `Filter` that selects its rows, and the
order, bound and page to return them in. Every part of it has a meaning the core
defines and every `DataLayer` must honour, so the in-memory layer in a test and
a SQL layer in production return the same rows for the same read.

```mermaid
flowchart LR
  CALLER["caller<br/>read::&lt;Todo&gt;().filter(…)"] -->|"Filter + params"| ACT

  subgraph resource["read action — resource-side"]
    direction TB
    ACT["Query<br/>(filter · sort · limit · params)"]
    PREPS["Preparation pipeline<br/>turn params into filters · scope · cap"]
    ACT --> PREPS
  end

  PREPS -->|"+ tenant predicate<br/>Related → In"| LAYER

  subgraph layer["DataLayer — infrastructure-side"]
    direction TB
    BIND["Filter → native read<br/>(SQL WHERE, index scan, API call)"]
  end

  LAYER["DataLayer.read(query)"] --> BIND
  BIND -.->|"part of a query it can't execute"| DEGRADE["Error::Unsupported"]

  classDef req fill:#c99a3f,stroke:#997224,color:#1a1614;
  classDef store fill:#4a7c6f,stroke:#31564d,color:#fff;
  class CALLER,ACT,PREPS req;
  class LAYER,BIND,DEGRADE store;
```

- **A small, SQL-shaped filter.** `Filter` is comparisons (`eq`, `ne`, `lt`,
  `lte`, `gt`, `gte`), `in`, `is_null`, and `and` / `or` / `not`, with SQL's
  null rules (a comparison against a null is unknown, three-valued logic). A
  SQL layer translates it directly; a layer with no query language applies it
  in process with `Filter::matches`, which is what the in-memory layer does.
- **The domain checks every filter before the layer sees it.** Every attribute
  a filter names must be declared on the resource (`Error::Invalid` otherwise),
  so a layer can use them as column names. `Filter::Related` (rows related to a
  row matching some filter) is resolved by the domain into an `In` over the join
  key — reading the related rows under the caller's tenant — so layers never
  handle relationships.
- **Tenancy is a predicate, not a convention.** Under the `Attribute` tenant
  strategy the domain adds `tenant_attr = tenant` to the filter, so any layer
  that applies the filter is tenant-isolated. A partitioning layer reads
  `Query::tenant` instead. The tenant and the actor come from the `Context`,
  never from caller input.
- **`params` are inputs for preparations, not filters.** A read action's
  `Preparation`s may take free-form inputs — a search term, a flag — from
  `Query::params` and turn them into filter predicates. Data layers ignore
  `params`.
- **Degradation is explicit.** A layer that cannot execute some part of a query
  returns `Error::Unsupported` rather than returning a different set of rows.
- **Every read is bounded.** `Query::limit` is the one bound the core owns and
  every layer must honour. A caller who sets it has stated a deliberate page
  size; a caller who doesn't gets the domain's `max_rows` ceiling
  (`DEFAULT_MAX_ROWS` = 10,000) pushed down instead — so no read can pull an
  unbounded result set into memory by omission. The ceiling is applied by asking
  for **one row more** than it allows: if that row comes back, the read is
  *refused* (`Error::Unsupported`, naming the ways out) rather than truncated,
  because a silently partial answer is worse than an error. Unbounded reads stay
  possible and stay visible — `DomainBuilder::unbounded_rows()`. A layer that
  returns more rows than it was handed has broken the contract, and the domain
  says so (`Error::DataLayer`) instead of trusting the overrun.
- **Sorted reads and keyset pagination.** `Query::sort` is the second bound-like
  contract point: a compound order the layer must honour, checked against the
  resource's declared attributes at request time so a typo fails before the layer
  sees it. It is what makes `limit` mean *the first N* rather than *an arbitrary
  N* — a bounded read of unordered rows is a subset, not a page. `ReadRequest::page`
  runs the read and returns a `Page`, whose `cursor()` is an opaque position
  built from the last row's sort-key values; feeding it back through `.after()`
  resumes strictly past it. Because the cursor is a keyset and not an offset,
  paging neither skips nor repeats rows when the data changes underneath it. A
  short page reports no cursor, so the caller learns it has reached the end
  without an extra round trip. The cursor is built from the **raw** rows before
  redaction — a sort key the caller may not read is still a valid position, and
  redaction must not silently move where the next page starts.
- **Offset pagination, for random access only.** `Query::offset` is the second
  paging model: skip N rows of the sorted order, then apply the row bound. It
  exists because a keyset cursor cannot do the one thing a numbered pager needs —
  jump straight to page *n* — and it is deliberately the weaker choice, since a
  row inserted or removed before the offset shifts every later row, so a caller
  walking offsets can see a row twice or miss it. The two models are mutually
  exclusive on one query, and both require a sort; a read carrying an offset with
  no order, or an offset *and* a cursor, is refused as `Invalid` before the layer
  is reached, alongside the other shape checks. `ReadRequest::offset_page`
  returns an `OffsetPage`, which answers `has_more()` by reading one row past the
  page and dropping it, so the caller never pays a round trip to find the end —
  and is never handed the probe row. It exposes no total: the layer was never
  asked to count, and the core does not make it.

- **Nested loads are depth-bounded.** A load path is caller-shaped
  (`"comments.author.posts"`) and each level fans out over the rows the level
  above returned, so depth is bounded by `max_load_depth` (`DEFAULT_MAX_LOAD_DEPTH`
  = 4) exactly as width is bounded by `max_rows`. It matters because the
  relationship graph may be **cyclic** — `author → posts → author → …` is a legal
  declaration — so without a ceiling a caller can walk it as far as they care to
  type. The check runs on the requested paths **before any read issues**, not even
  the top-level one: a request that cannot be served whole is refused whole, since
  serving its first level and truncating the rest would return a partial object
  graph indistinguishable from a complete one. There is deliberately no unbounded
  opt-out; the cost of a deep load is multiplicative in a way a row bound cannot
  cap.

### Optimistic concurrency — preventing lost updates

A read-modify-write through `update` is two round trips, and between them another
writer can land. Without a version check the second write silently overwrites the
first: no error, no trace, and the lost change is only discovered later, if ever.

A resource opts into protection by naming its version column —
`#[attribute(version)]` on a derived field, or `Resource::version_attribute` — identified **by name** exactly as `primary_key`
is, and validated when the domain is built (declared, and integer-typed) so a typo
fails at construction rather than quietly disabling the guarantee.

The mechanism is deliberately thin. Every update on such a resource must carry
the version it read — the caller's own param, because that is the value it
actually saw; defaulting to the stored row's version would compare the row
against itself and always pass. The domain stamps the **next** version
authoritatively over whatever the caller sent (as it already does for the tenant),
then calls `DataLayer::update_versioned`, whose contract is that the compare and
the write are **one atomic step**. A stale version fails with `Error::Conflict` —
a legitimate outcome to retry, distinct from `Contention` (a lock was never
taken) and from a fault.

The core ships no retry loop, no version generator, and no snapshot store: it
supplies the check and the error, and re-applying the change is the caller's.
Layers that cannot do a conditional write **decline** (`update_versioned`
defaults to `Error::Unsupported`) rather than degrading to an unconditional
update — the same "degradation is explicit, never silent" rule as everywhere
else. The conformance kit checks all three behaviours, including that a stale
write is actually refused.

**Redaction declares itself.** Attribute redaction consults every matching policy
once **per row per attribute**, so at the default `max_rows` ceiling one read can
make tens of thousands of policy calls. `Policy::votes_on(check)` lets a policy
say which checks it votes on — `Admit`, for example, votes on operations only —
and the domain then skips it, both in the set-level "is this pass needed at all"
check and inside the per-attribute scan, so a set mixing both kinds only pays for
the policies that actually redact. It defaults to **`true`** for every check, the
fail-safe direction: a policy that says nothing is still consulted, so it can only
ever remove work a policy explicitly disclaimed.

### Typed queries — `read`, reached through `domain.query`

The param-bag read above returns rows of the resource being read. Sometimes you
want a read whose **result is a custom shape** — a projection, a join, a rolled-up
aggregation that isn't any one stored resource. That is what `domain.query` is
for. It is **not a new path**: it is the ordinary `Read` — same
read operation gate, same attribute redaction into a `ReadReport` — entered
through a different method so it can return a **user-declared aggregation
resource** instead of the base resource's rows.

You declare the aggregation as its own `Resource` (its attributes are the
projected/derived columns), write a query trait for it, and `impl` that trait on
your concrete backend with the hand-written read (the SQL join, the `GROUP BY`).
Because the method is generic over the query type, it can't ride the erased
`Arc<dyn DataLayer>` — it runs against the **concrete backend** through
`Context<B>`, alongside (not through) the erased CRUD the `Domain` already holds:

```rust
// The aggregation is a normal Resource — its attributes are the result columns,
// and its Read policies gate + redact the result. `read_only` gives it a single
// `read` action instead of the CRUD set.
#[derive(Resource, Default)]
#[resource(name = "todo_stats_by_owner", read_only)]
struct TodoStatsByOwner { owner_id: String, open_count: i64, done_count: i64 }

// A capability the query needs; the concrete backend implements the ones it
// supports (this is where your own code plugs in — one trait per query).
#[async_trait]
trait TodoStats {
    async fn todo_stats_by_owner(&self) -> Result<Vec<Record>>;
}

#[async_trait]
impl TodoStats for PostgresLayer {
    async fn todo_stats_by_owner(&self) -> Result<Vec<Record>> {
        // hand-written SELECT owner_id, COUNT(*) FILTER (…) … GROUP BY owner_id
    }
}

// The typed query itself: names the result resource and runs against the
// concrete backend B (bounded on the capability it needs). Off the action
// pipeline — no changeset, no preparations, no events.
struct StatsByOwner;
#[async_trait]
impl<B: Store + TodoStats> TypedQuery<B> for StatsByOwner {
    type Resource = TodoStatsByOwner;
    async fn run(&self, ctx: &Context<B>) -> Result<Vec<Record>> {
        ctx.backend().todo_stats_by_owner().await
    }
}

// Called through the domain: authorize (as a Read of TodoStatsByOwner) →
// run against the concrete backend → redact the result rows.
let stats = domain.query(&ctx, StatsByOwner).await?;
```

Two things to hold onto:

- **It is authorized like any read of its result resource.** The `Read` policy
  surface of `TodoStatsByOwner` applies: the operation gate must admit under
  default-deny, and its attributes redact under their own policies (use
  `query_authorized` for the `ReadReport` of what was hidden). Nothing about
  going through `query` weakens authorization — it just changes the shape that
  comes back.
- **Scoping the read is still the implementor's job.** Policies gate and redact
  the *result*; they don't inject a tenant/actor predicate into your hand-written
  query. A typed query over a tenant-scoped aggregation must filter by
  `ctx.tenant()` itself, exactly as a `DataLayer::read` impl must.

---

## The registry, as data

`Domain::schema()` hands the validated registry back as an inspectable,
serializable `DomainSchema` — every resource's attributes (with their types
mapped off the declared Rust type), relationships, aggregates, computed fields,
actions, primary key, storage name and tenant strategy. It is a pure projection:
no I/O, no clock, no layer, no policy evaluation, and byte-stable across runs.
`to_json_schema()` renders the same thing as a JSON Schema 2020-12 document,
with what JSON Schema has no word for (relationships, actions, aggregates)
riding along under an `x-ash` key rather than being dropped.

This is what makes "model your domain, derive the rest" mean something outside
the executor: an API description, an admin UI, a client type, a fixture
generator and a doc page can all be generated from the same declaration the
pipeline runs, instead of being hand-maintained beside it.

It describes the **declared** shape, never a per-caller view. Attribute redaction
is decided per row and per actor at read time, so no static document can say what
a given caller will see; the schema reports only the static fact — whether a
policy is scoped to an attribute by name.

---

## Layered view

Who calls whom, top to bottom: your application drives the domain; the domain
only ever talks to traits; your infrastructure implements them.

```mermaid
flowchart TB
  subgraph app["Application layer — your code"]
    direction LR
    HTTP["HTTP / CLI / jobs"]
    TYPED["typed verbs<br/>domain.create::&lt;Todo&gt; · read · run"]
  end

  subgraph dl["Domain layer — ash-domain"]
    direction LR
    DOM["Domain<br/>executor"]
    RES["Resources · Actions<br/>Attributes · Aggregates"]
    POLS["PolicySet"]
  end

  subgraph traits["Trait layer — object-safe traits you implement"]
    direction LR
    DLT["DataLayer"]
    PC["Policy"]
    EXT["Extension"]
    EH["EventHandler"]
    CLK["Clock · IdGenerator"]
  end

  subgraph infra["Infrastructure — your impls + ash-* crates"]
    direction LR
    PG["memory · SQLite<br/>Postgres · remote"]
    OPA["OPA · Cedar<br/>REST authz"]
    ASH["ash-log · ash-fsm<br/>ash-lock · ash-time"]
    MSG["broker · job runner<br/>webhooks"]
  end

  HTTP --> TYPED --> DOM
  HTTP --> DOM
  DOM --> RES
  DOM --> POLS
  DOM --> DLT
  DOM --> EXT
  DOM --> EH
  DOM --> CLK
  POLS -.-> PC
  DLT --> PG
  PC --> OPA
  EXT --> ASH
  EH --> MSG

  classDef core fill:#c65d3b,stroke:#8f3f26,color:#fff;
  classDef store fill:#4a7c6f,stroke:#31564d,color:#fff;
  classDef policy fill:#7c6f9c,stroke:#564d70,color:#fff;
  class DOM core;
  class DLT,PG store;
  class POLS,PC,OPA policy;
```

---

## System architecture

One diagram per execution path — each action kind flows through a different
subset of the machinery, so they are drawn separately rather than merged.

```mermaid
flowchart TB
  subgraph build["Built once · Send + Sync · shared across threads"]
    direction TB
    CFG["DomainBuilder<br/>resources · extensions · policies<br/>event_handlers · clock · id_generator"]
    DC["DomainContext<br/>shared clients (by type)<br/>http · cache · pools"]
    DOM(["Domain<br/>registry + executor"])
    CFG --> DOM
    DC --> DOM
  end

  CTX["Context&lt;B&gt;<br/>actor · tenant · id · meta<br/>backend B · extensions"]
  CALL{{"domain.run(name, ActionInput)<br/>one entry point · dispatch by ActionKind + input shape<br/>→ ActionOutcome (raw Records)"}}
  DOM --> CALL
  CTX --> CALL

  subgraph wpath["Write path — create · update · destroy"]
    direction TB
    W0["update/destroy only:<br/>fetch original · tenant-check<br/>(destroy stages no params)"]
    W1["stage params → Changes<br/>defaults · tenant<br/>id (IdGenerator)"]
    W2["PolicySet.authorize<br/>(default-deny)"]
    W3["Extensions.before_action"]
    W4["run Validations<br/>(consumer-registered)"]
    W5[("DataLayer<br/>persist")]
    W6["Extensions.after_action"]
    W7["EventHandlers → DomainEvent"]
    W0 --> W1 --> W2 --> W3 --> W4 --> W5 --> W6 --> W7
  end

  subgraph rpath["Read path — Domain::read (builder) · run (read action)"]
    direction TB
    R1["bind params → read<br/>Preparations · tenant scope"]
    R2["policy check: Operation (read)<br/>(default-deny)"]
    R3["Extensions.before_read"]
    R4[("DataLayer<br/>read<br/>(applies the filter)")]
    R5["Extensions.after_read<br/>attribute redaction → ReadReport"]
    R6["loaded shapes only:<br/>relationships · Aggregates · Computed<br/>(over the redacted rows;<br/>loads & aggregates re-authorized)"]
    R1 --> R2 --> R3 --> R4 --> R5 --> R6
  end

  subgraph gpath["Generic path — ActionKind::Generic"]
    direction TB
    G1["PolicySet.authorize<br/>(default-deny)"]
    G2["Extensions.before_action"]
    G3["HandlerContext derived<br/>handler.run"]
    G4["EventHandlers → DomainEvent"]
    G1 --> G2 --> G3 --> G4
  end

  CALL --> W0
  CALL --> R1
  CALL --> G1

  G3 -. "client::&lt;T&gt;()" .-> DC
  W2 -. "a Policy may call out to<br/>OPA · Cedar · REST<br/>backend failure → Error::PolicyError" .-> POLC["external policy engine"]
  W7 -. "consumer projects" .-> NOTIFY["Notification · Publisher · JobQueue"]

  classDef core fill:#c65d3b,stroke:#8f3f26,color:#fff;
  classDef store fill:#4a7c6f,stroke:#31564d,color:#fff;
  classDef policy fill:#7c6f9c,stroke:#564d70,color:#fff;
  classDef req fill:#c99a3f,stroke:#997224,color:#1a1614;
  class DOM,CALL core;
  class W5,R4 store;
  class W2,R2,G1,POLC policy;
  class CTX,G3 req;
```

Notes on the paths:

- **One entry point, dispatched by kind.** Every action runs through
  `domain.run::<R>(&mut ctx, name, input)`. The action is resolved by
  name, and its declared `ActionKind` selects the path: `Create`, `Update`,
  `Destroy`, `Read`, or `Generic` (the handler). The [`ActionInput`] must have the
  shape that kind expects — params for a create, id + params for an update, an
  id for a destroy, a query for a read — or the call is rejected as `Invalid`
  before anything runs, so an action can never perform an operation other than
  the one it declares. The result is an `ActionOutcome` carrying raw
  `Record`s (`Record` / `Records` / `Value` / `Unit`); project it into the
  resource's typed `Data` with `.into_data()` / `.into_data_vec()`. The typed
  verbs `domain.create::<R>` / `update` / `destroy` are thin wrappers over this
  one call — they run the first action of their kind the resource declares and
  project the outcome back — so there is exactly one execution surface
  underneath. The erased read arm resolves no `load`/`aggregates`/`computed` and **rejects** a
  query carrying them (`Error::Invalid`, never a silent drop); build its input
  with `Filter`, which cannot carry them.
- **Reads have a typed, composable front door: the `Domain::read::<R>(&ctx)`
  builder** (`ReadRequest`). It names the resource once, by type (no resource
  string to mismatch — the executor stamps `Query::resource` on every read
  path), and tracks *loads* and *report* in its type-state, so the requested
  combination decides the output: plain → `Vec<R::Data>`, `.with_report()` →
  `AuthorizedRead<_>`, `.load(…)`/`.aggregate(…)`/`.computed(…)` →
  `Vec<Loaded<_>>`, both → `AuthorizedRead<Loaded<_>>`. `.filter(f)` narrows the rows (repeated calls combine
  with **and**); `.param(k, v)` / `.params(bag)` set inputs for the action's
  preparations. Ordering and paging: `.sort_asc`/`.sort_desc` with
  either `.after(cursor)` or `.offset(n)`, finished by `.page()` or
  `.offset_page()`.
  `get(id)` and `explain()` are its one-row and dry-run terminals; typed
  queries still use `query` (see above).
- **Authorization runs first on every path** — only pure staging (the action's
  declared changes, defaults, stamps, and the bound read from its preparations)
  precedes it, so policies judge the changeset/read **as the caller staged it**.
  Nothing that changes state or is visible to the caller happens for a denied
  request: no effecting extension hook fires, no lock is acquired, and validation
  validity is never reported before the gate (a denied caller sees `Forbidden`,
  never `Invalid`). The sole exception is the read-only `on_denied` extension
  hook, which the executor calls *at* the gate so a denial can be **recorded**
  (the audit extension emits an `AuditResult::Denied` event); it cannot alter the
  outcome or leak anything to the caller.
- **Extensions run *inside* the authorization gate — a trust boundary.** Policies
  gate the caller; extensions (`W3`/`W6`, `R3`/`R5`, `G2`) are
  deployment-installed, domain-side code trusted to uphold the rules from within.
  Two intentional consequences: a write extension's `before_action` runs *after*
  the gate and may mutate the changeset (those edits are **not** re-authorized),
  and a read extension's `after_read` (`R5`) sees rows **before** attribute
  redaction (the un-redacted values). Install only code you trust with unredacted
  data and unchecked changeset edits.
- **Authorization is default-deny, admit-on-affirmative.** An operation is
  forbidden unless some matching policy affirmatively **allows** it, and any
  matching policy may **veto** it (`Forbid`/`Error` win). Crucially, *matching a
  scope is not consent*: a policy may match a target and abstain
  (`NotApplicable`), so registering a field-redaction policy never widens the
  operation gate — adding a policy can only narrow access, never open it. An
  empty `PolicySet` denies everything; to admit operations, register a policy
  that affirmatively allows (`Admit`, or your own), or state
  `PolicySet::permissive()` to run open. (Attribute *visibility* within an
  authorized read is the documented exception: fields are visible unless a
  policy forbids them, since default-denying un-policied fields would redact
  primary keys.)
- **Validations run on writes only** and are entirely consumer-supplied — the
  core ships no built-in attribute validation. A write action's registered
  `Validation`s run after `before_action`, before persist, and abort with
  `Error::Invalid` on rejection. Reads are authorized but not validated; read
  *input* is instead checked by the domain (a filter or sort key naming an
  undeclared attribute is `Error::Invalid`) and shaped by the read action's
  `Preparation`s, before the layer is touched.
- **Event delivery is post-commit and best-effort** (`W7`, `G4`). By the time
  handlers run, the write is committed and *cannot be rolled back*. Handlers
  fire in registration order; the first `Err` stops the rest and propagates as
  the action's result, so a CRUD call can return `Err` on a row that is
  committed and readable. Delivery is in-process and un-retried; a handler that
  must not block the action swallows its own failures. For durable delivery,
  stage the event into an outbox inside the write's own transaction with
  `EventStager::stage` (see the top of this document).
- **`HandlerContext` exists only on the generic path** — it is derived per
  handler run and **consumed** (`complete(self)`) when the handler returns, so
  reusing a spent context is a compile error, not a runtime panic.
- **Loaded extras** (relationships, aggregates, computed fields) apply
  only when the caller asks for them; loaded relations are gated like a direct
  read of the destination resource, and an aggregate is authorized like a read
  of its destination *before* the layer is asked to compute it (push-down
  included). A load carries **no caller-supplied action name** (the caller named
  an action on the source, not the destination), so it authorizes the
  destination under that resource's **first declared `Read` action** (falling
  back to `"read"`) — register an admit there to permit the load under
  default-deny. Computed fields run over the **already-redacted** rows — a
  `Computer` never sees a value an attribute policy hid — and aggregate /
  computed *outputs* are themselves redactable under their declared names.
  Reads take `&Context` (shared), so relationship loads at each level, aggregate
  push-downs, and per-row computed fields all resolve concurrently.
- **The layer executes the query; the domain checks its shape.** Every read
  reaches the layer through one point that verifies the filter names only
  declared attributes and holds no unresolved `Related`. Relationship filters
  are resolved into an `In` key-set by the executor first, reading the related
  keys through the abstract data layer under the caller's tenant.
- **Any authorize step** (`W2`, `R2`, `G1`) may be backed by an external engine behind a `Policy`;
  a backend failure fails closed as `Error::PolicyError`, distinct from a
  deliberate `Error::Forbidden`.
- **The registry is validated when the domain is built** (`DomainBuilder::build`,
  or `try_build` for the fallible form): unknown relationship destinations, missing join attributes, aggregates
  over undeclared relationships, name collisions, and policies scoped to
  nonexistent targets all fail at construction, not at request time.

---

## The context model — three scopes

```mermaid
flowchart LR
  subgraph domain_scoped["Domain-scoped · lives with the Domain"]
    DC["DomainContext<br/>shared clients by type<br/>builder.client() · client::&lt;T&gt;()"]
  end

  subgraph request_scoped["Request-scoped · one unit of work"]
    CTX["Context&lt;B&gt;<br/>actor · tenant · id<br/>meta · Extensions · backend B"]
  end

  subgraph handler_scoped["Handler-scoped · derived per run"]
    HC["HandlerContext&lt;'a&gt;<br/>domain handle · read-only actor/tenant/meta<br/>scratch bag · complete() · serialize()"]
  end

  DC -->|"owned by the Domain"| DOMAIN([Domain])
  CTX -->|"&mut into writes/generic · &shared into reads"| DOMAIN
  DOMAIN -->|"derives on each handler run"| HC
  HC -. "client::&lt;T&gt;()" .-> DC
  HC -. "reads" .-> CTX

  classDef d fill:#c65d3b,stroke:#8f3f26,color:#fff;
  classDef r fill:#c99a3f,stroke:#997224,color:#1a1614;
  class DC,DOMAIN d;
  class CTX,HC r;
```

Solid arrows are ownership/dataflow into the domain; dashed arrows are what the
derived handler context can *reach*.

- **`DomainContext`** — filled **once** through `DomainBuilder::client` /
  `closable_client`, owned by the domain for its lifetime. Holds long-lived **shared clients** (HTTP, cache
  pools, external service handles), keyed by type.
- **`Context<B>`** — the **per-unit-of-work** handle. Request-scoped state:
  `actor`, `tenant`, correlation `id`, `meta`, a typed `Extensions` bag, and a
  backend `B` (the data layer). Created fresh per request. Writes and generic
  actions take it `&mut` (they stage into it); reads take it `&Context` (shared),
  which is what lets a read's relationship loads, aggregate push-downs,
  and computed fields resolve concurrently.
- **`HandlerContext<'a>`** — **derived per handler run**. Read-only view of
  actor/tenant/meta, a handle to the domain, `client::<T>()` access to the
  `DomainContext`'s clients, and its own `scratch` bag. `complete(self)`
  **consumes** it when the run ends (yielding the scratch bag), so a spent
  context can't be reused — enforced by the compiler, not a runtime check. The
  handler **may choose** to return a `serialize()`d snapshot of its context
  alongside its result; nothing is fed back into the domain.

---

## Putting it together

A single `Todo` resource, declared with `#[derive(Resource)]`: the default CRUD
actions, a **custom `complete` action**, one derived read value, an owner-only
authorization rule, and a filtered read. One block covers declaration, behavior,
build, and the ways an action is run — the typed verbs *and* the single `run`
entry point they wrap.

```rust
// 1. Declare the resource. The derive infers one Attribute per field and emits
//    the default CRUD actions (`create` / `read` / `update` / `destroy`),
//    `type Data = Self`, and the Record conversions.
//
//    `#[action(update, name = "complete", change = mark_done)]` declares ONE
//    custom action beyond the CRUD set and the change it runs (below).
#[derive(Resource, Default)]
#[resource(name = "todo")]
#[action(update, name = "complete", change = mark_done)]
#[computed(name = "age_days", with = age_days)]
struct Todo {
    #[attribute(primary_key)]
    id: String,
    title: String,
    #[attribute(default = false)]
    done: bool,
    owner_id: String,
    // Timestamps are set by a consumer `Change` that stamps `created_at` from
    // the Clock, not by attribute metadata.
    created_at: i64,
}

// 1b. Behavior, written as plain functions. `#[ash_domain::change]` turns
//     `mark_done` into a type implementing `Change`, which `change = mark_done`
//     above names; `#[ash_domain::computer]` does the same for the computed
//     field.
#[ash_domain::change]
async fn mark_done(cs: &mut Changeset) -> Result<()> {
    cs.set_attribute("done", true);  // the caller need not pass it
    Ok(())
}

#[ash_domain::computer]
async fn age_days(row: &Record) -> Result<Value> {
    let created = row.get("created_at").and_then(Value::as_int).unwrap_or(0);
    Ok(Value::Int((now_millis() - created) / 86_400_000))
}

// 2. Authorization: an owner may only change their own todos. Under
//    default-deny the policy must *affirmatively* admit; a resource with no
//    admitting policy stays forbidden.
#[ash_domain::policy]
fn owner_only(req: &PolicyRequest) -> Decision {
    if req.check != PolicyCheck::Operation {
        return Decision::NotApplicable;
    }
    let actor = req.actor.and_then(|a| a.get("id"));
    let owner = req.original().and_then(|row| row.get("owner_id"));
    match (req.kind, actor, owner) {
        (ActionKind::Read | ActionKind::Create, _, _) => Decision::Allow,
        (_, Some(a), Some(o)) if a == o => Decision::Allow,
        _ => Decision::Forbid("not the owner".into()),
    }
}
let policies = PolicySet::new()
    .with(ScopedPolicy::resource("todo", "owner-only", Arc::new(owner_only)));

// 3. Build the domain once.
let app = Domain::builder().register::<Todo>().policies(policies).build();

// 4. Per request: a Context carrying who is acting, over a data layer — here the
//    reference in-memory layer.
let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
ctx.set_actor(current_user);

// 5a. Write via the typed verb — returns a typed `Todo`, not a Record.
let todo: Todo =
    app.create::<Todo>(&mut ctx, record! { title: "Ship v1" }).await?;

// 5b. The SAME action via the single entry point, by name; the outcome carries
//     raw Records, projected back with `.into_data()`. `create` above is
//     exactly this call, wrapped.
let todo: Todo = app
    .run::<Todo>(&mut ctx, "create",
        ActionInput::create(record! { title: "Ship v1" }))
    .await?
    .into_data::<Todo>()?;

// 5c. Read — the typed builder names the resource once, by type; what you
//     request decides what `.await` returns. `computed` moves the request into
//     the loaded shape (rows come back as `Loaded<Todo>`, resolved over the
//     redacted rows).
let open = app
    .read::<Todo>(&ctx)
    .filter(filter!(Todo: !done))   // field names and types checked at compile time
    .limit(10)
    .computed("age_days")
    .await?;

// 5d. The custom action, by name. Fires the todo.complete DomainEvent
//     post-commit.
let done: Todo = app
    .run::<Todo>(&mut ctx, "complete", ActionInput::update(todo.id, record! {}))
    .await?
    .into_data()?;

// 5e. Typed query — a `read` reached through `query`, returning a custom
//     aggregation resource. Authorized/redacted as a Read of its result resource;
//     runs against the concrete backend (generic over B), off the action path.
let stats = app.query(&ctx, StatsByOwner).await?;
```

> One execution surface underneath: the typed verbs are wrappers over the same
> `run` the by-name caller uses, so both reach the identical authorized
> pipeline. The `Domain` is `Send + Sync + Clone`, so `app` can be cloned across
> a thread pool: one domain, a fresh `Context` per request.
