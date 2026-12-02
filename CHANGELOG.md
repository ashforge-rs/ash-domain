# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] — 2026-12-02

### Fixed

- An `EventStager` now runs even when no `EventHandler` is registered. Before,
  a domain with only a stager committed its writes and staged nothing, without
  an error, so its outbox stayed empty. Registering both (as the docs' examples
  did) hid it. Released versions have the bug: until you upgrade, register an
  event handler that does nothing next to your stager.
- With the `trace` feature, action futures are `Send` again, so actions can run
  in an HTTP handler or a spawned task. Spans are now attached to the future
  instead of held as an entered guard across `.await`s.
- In the `sandbox`, a fault aimed at a write inside a transaction now fails that
  write when it is issued. Before, it fired while commit applied the buffered
  writes: earlier ones stayed applied, and the log showed every write as `ok`
  with no commit or rollback. A commit that fails while applying is now recorded.

### Added

- `#[action(...)]` on `#[derive(Resource)]` attaches behaviour: `change = …`,
  `validate = …` (create / update), `prepare = …` (read) and `handler = …` for
  the new `generic` kind. Declaring an action with a default's name (`"create"`,
  …) replaces that default. A step on a kind that never runs it is a compile
  error. `#[resource(actions = path)]` appends hand-built `ActionDef`s.
- Attribute macros `#[ash_domain::change]`, `#[validation]`, `#[preparation]`,
  `#[policy]`, `#[handler]` and `#[computer]` turn a plain function into a type
  implementing `Change`, `Validation`, `Preparation`, `Policy`,
  `GenericHandler` or `Computer`.
- `#[attribute(version)]` marks a field as the resource's optimistic-concurrency
  row version (`Resource::version_attribute`), and
  `#[computed(name = "...", with = …)]` declares a computed field
  (`Resource::computed`) — both previously required a hand-written impl.
- `record!` also accepts `name: value` pairs (`record! { title: "x", done: false }`)
  alongside `"key" => value`.
- `impl From<Option<T>> for Value`: `None` becomes `Value::Null`.
- `filter!(Type: condition)` writes a `Filter` as a Rust condition over a
  derived resource's fields — `filter!(Todo: !done && (priority >= 3 || owner.is_null()))`.
  Field names and value types are checked at compile time; `field == None`
  (which never matches) is rejected in favour of `field.is_null()`.
  `field!(Type: name)` is a compile-checked attribute name, e.g. for sorting.

- Any function `fn(resource: &str, pk: &str) -> impl Into<Value>` is an
  `IdGenerator`, and `DomainBuilder::id_generator` takes the generator directly:
  `.id_generator(my_ids)` (previously `.id_generator(Arc::new(MyIds))`).

### Performance

- The in-memory layer answers a primary-key lookup (`get`, key-set loads)
  directly instead of scanning, and filters rows before cloning them: a `get`
  over 1,000 rows went from 349 µs to 1.8 µs, a filtered read from 411 µs to
  119 µs. Benchmarks live in `benches/pipeline.rs` (`cargo bench`).
- Each resource's actions are built once, when the domain is built, instead of
  on every call.

### Dependencies

- `ash-lock` 0.2 (its `etcd` feature moved to `etcd-client` 0.21; the default
  in-memory backend is unchanged), `ash-log` 0.1.1, `ash-fsm` 0.1.1, and `syn`
  3.0.10 for the derive macros.

### Examples

- `todo_sqlite` is now a complete SQLite `DataLayer`: update, destroy,
  conditional (versioned) writes, all-or-nothing batches and cursor paging,
  driven by a table description. Its tests run the conformance kit
  (`cargo test --example todo_sqlite`), and CI runs them.
- New `petstore`: the Swagger Petstore's 19 operations over HTTP on PostgreSQL,
  with a transactional `Store`, an outbox that writes an `events` table, typed
  queries, policies and password hashing. The same operations are available as
  a command line, and `PETSTORE_STORE=sqlite` runs it on SQLite instead. CI
  tests it against both, and its domain under the `sandbox`.

### Tooling

- CI now also builds the docs with warnings as errors, builds and tests with
  every optional feature off, runs `cargo deny` (advisories, licenses, bans,
  sources for shipped dependencies; see `deny.toml`) and `cargo semver-checks`
  against the published crate. `make ci` runs the local equivalent.
- `filter!`'s `{ expr }` splice no longer triggers an `unused_braces` warning in
  the caller's code on Rust 1.88.

### Documentation

- New `QUICKSTART.md`: a step-by-step guide (resources, CRUD, filtering,
  behaviour, authorization, multitenancy, a real database), compiled and run as
  `tests/quickstart.rs`.
- `README.md` and the crate-level docs rewritten for the new API.
- `ARCHITECTURE.md` is now a one-page map; the detail moved to short topic pages
  under `docs/architecture/` (resources, actions, reads, authorization, tenancy,
  storage, context, events and extensions). The outdated design note
  `docs/transactions.md` is folded into `docs/architecture/storage.md`.

### Changed (breaking)

- `ActionKind::Write` is replaced by `Create`, `Update` and `Destroy`, and
  `ActionDef::write` by `ActionDef::create` / `update` / `destroy`. An action now
  performs only the operation it declares: input of the wrong shape (for example
  `ActionInput::destroy` sent to a create action) is rejected with
  `Error::Invalid`. `Changeset::kind` and `DomainEvent::kind` report the precise
  operation. The schema export's action `kind` is now `"create"` / `"update"` /
  `"destroy"` instead of `"write"`.

  **Migration:** replace `ActionDef::write("create")` with
  `ActionDef::create("create")`, and likewise for update and destroy actions.
  Code matching `ActionKind::Write` can use `kind.is_write()`.

- `Policy` has a single method, `authorize(&self, &PolicyRequest) -> Decision`,
  in place of `authorize`, `authorize_read`, `authorize_attribute_read` and
  `authorize_attribute_write`. `PolicyRequest::check` (`Operation`,
  `AttributeRead`, `AttributeWrite`) says which question is asked, and the new
  `PolicyRequest::kind` gives the operation. The request also carries the full
  `changeset`, so a policy can see the persisted row of an update or destroy
  (`req.original()`) and the tenant (`req.tenant()`).
- `PolicyClient` and `ClientPolicy` are removed: an external engine (OPA,
  Cedar, a REST service) now implements `Policy` directly. `AllowAll` is removed
  in favour of the identical `Admit`. `Policy::redacts()` is replaced by
  `Policy::votes_on(check)`, which also lets a policy skip attribute-write
  checks. `PolicyCheck::Write` / `Read` are merged into `PolicyCheck::Operation`.
- `PolicySet::authorize_*` and `PolicySet::explain_*` are no longer public; use
  `Domain::explain_write` / `explain_read` for dry runs.

  **Migration:** move each old method's body into one `authorize`, branching on
  `req.check` (and `req.kind` to tell reads from writes), and return
  `Decision::NotApplicable` for the checks it used to leave at the default. A
  `PolicyClient` impl becomes a `Policy` impl with the same body; drop the
  `ClientPolicy::new` wrapper.

- Reads carry a typed `Filter` (`Query::filter`): comparisons, `is_in`,
  `is_null`, `and` / `or` / `not`, and `Filter::related` for relationship
  filters, with SQL null semantics. Every `DataLayer` must apply it;
  `Filter::matches` evaluates it in process. The domain rejects a filter naming
  an undeclared attribute with `Error::Invalid`. `datalayer::conformance` checks
  filter support.
- `Query::params` is now only input for a read action's preparations; data
  layers ignore it. Removed: `query::reserved` (`__ash_in` / `__ash_relates`),
  `Query::as_key_set`, `Query::relates`, `Query::relates_filter`, the in-memory
  layer's `eq` / `sort` / `limit` / `offset` / `cursor` params
  (`datalayer::memory::params`), and the old param-bag `Filter` struct.
- `ReadRequest::filter(key, value)` is now `ReadRequest::filter(Filter)`; the old
  behaviour is `ReadRequest::param(key, value)`.

  **Migration:** a data layer replaces its param interpretation with a
  translation of `query.filter`, plus `sort` / `after` / `offset` / `limit`.
  Callers replace `.param("eq", …)`-style filtering with
  `.filter(Filter::eq(…))`, `.param("limit", n)` with `.limit(n)`, and
  `Query::relates(r, rel, bag)` with `Query::new(r).filter(Filter::related(rel, f))`.

- `DataLayer::aggregate` takes the tenant-scoped `Query` of related rows and the
  `group_by` attribute, in place of `(destination, destination_attribute, keys)`.
  **Migration:** build the push-down from `query.filter` (which holds
  `group_by IN (keys)` and the tenant predicate) and `query.resource`.

- **One way to run actions.** `Domain::create::<R>`, `create_many`, `update` and
  `destroy` run the first action of that kind the resource declares (no longer
  the literal names `"create"` / `"update"` / `"destroy"`); `Domain::read::<R>`
  is the read builder; `Domain::run::<R>` (formerly `handle_action`) runs any
  action by name. Removed: `Domain::bind` / `Bound`, and the methods
  `#[derive(Resource)]` generated on the type (`Note::create`, `Note::read`,
  `Note::get`, `Note::update`, `Note::destroy`, `Note::create_many`, and one per
  custom action). `Domain::read_authorized` / `read_loaded` are no longer
  public; use `read(..).with_report()` / `.load(..)`.
- **One way to build a domain.** `Domain::builder()` only: `DomainConfig`,
  `Domain::new`, `Domain::try_new`, `erase` and `DomainBuilder::into_parts` are
  no longer public. `DomainBuilder::closable_client` registers a client that
  `Domain::close` shuts down. `Sandbox::config()` is now `Sandbox::builder()`.
- `ActionInput` has one constructor per operation, taking a `Record`:
  `create`, `create_many`, `update`, `destroy`, `read`, `generic`. The `_record`
  variants and the fallible `impl IntoRecord` forms are removed — the typed
  verbs take `impl IntoRecord` directly.
- `ActionResult` is merged into `ActionOutcome` (`ActionResult::None` is
  `ActionOutcome::Unit`); `Extension::after_action` receives `&mut ActionOutcome`.

  **Migration:** `Note::create(&domain, &mut ctx, x)` → `domain.create::<Note>(&mut ctx, x)`;
  `Note::get(&domain, &mut ctx, id)` → `domain.read::<Note>(&ctx).get(id)`;
  `Note::completed(&domain, &mut ctx, id, p)` →
  `domain.run::<Note>(&mut ctx, "completed", ActionInput::update(id, p.into_record()?))`;
  `domain.handle_action` → `domain.run`;
  `Domain::new(DomainConfig { resources: vec![erase::<A>()], policies, .. }, ctx)` →
  `Domain::builder().register::<A>().policies(policies).build()`.

- `GenericHandler` has one method, `run(&self, &mut Changeset, &mut HandlerContext)`,
  in place of `run(changeset, store)` plus the `run_ctx` override.
  `ActionDef::generic_lambda` takes `|changeset| async { … }`.
- Transactional-outbox staging moved from `EventHandler::stage` +
  `EventHandler::stages() -> bool` to its own `EventStager` trait, registered
  with `DomainBuilder::event_stager`. Overriding `stage` but forgetting the
  `stages()` flag used to skip staging silently on a non-transactional store.
- `#[derive(Projection)]` is replaced by `#[derive(Resource)]` with
  `#[resource(read_only)]`.

  **Migration:** a `GenericHandler` reaches the store through `ctx.store()`; an
  outbox handler moves `stage` into `impl EventStager` and is registered with
  both `.event_handler(h.clone())` and `.event_stager(h)`.

### Security

- Fixed an authorization bypass: because write actions did not declare their
  operation, a policy admitting only a create action also let a caller update or
  destroy any row by sending update- or destroy-shaped input to that action.
- Fixed tenant isolation depending on a data-layer convention: under the
  `Attribute` tenant strategy, reads were scoped through the in-memory layer's
  private `eq` param, so a layer that did not implement that convention returned
  every tenant's rows. The tenant is now a predicate in `Query::filter`, which
  every layer must apply and `datalayer::conformance` checks.
- Fixed relationship filters reading the related resource without tenant
  scoping, which let another tenant's rows decide which rows matched.
- The SQLite example no longer builds SQL from caller-supplied column names.
- Fixed hidden fields leaking through filters: a caller could filter on a field
  hidden from them (`salary > 100`) and learn its value from which rows came
  back. A hidden field now counts as unknown in the caller's filter, rows whose
  match depended on it are withheld (`ReadReport::withheld`), and sorting by a
  field hidden on a returned row is refused. Paging by a hidden sort key used
  to return an empty next page silently.
- Fixed relationship filters skipping the related resource's read policies:
  `Filter::related` now requires the caller may read the related resource, and
  applies its field rules.
- Fixed a caller-supplied `Query::across_tenants` / `Query::tenant` reaching the
  data layer: both now always come from the context.
- Fixed an update being able to change a row's primary key, leaving two rows
  with one key; it now fails with `Error::Invalid`.
- Fixed the default id generator handing out `{resource}-{n}` counter ids that
  restart at 0 in every domain: after a restart against a persistent store, or
  with two instances, creates collided with existing rows. `DefaultIdGenerator`
  now produces random UUID v4 strings, as documented.
- A typed read of a null value into a non-`Option` field (most often a field a
  policy hid) now names the field and says to make it an `Option`.
- Fixed cursor paging silently losing rows. With a sort key that tied, every
  row tied with the last row of a page was skipped (five equal rows, two per
  page, returned two). The domain now adds the primary key as the last sort key
  of every sorted read. Note that `Cursor::keys` therefore has one more value
  for a layer, and a sort on a primary key hidden from the caller can be read
  but not paged.
- Fixed sorting and paging over null values: the in-memory layer treated null
  as equal to every value, giving a wrong order and lost rows across pages.
  Nulls now sort first ascending and last descending, and `Query::sort`
  specifies this for every layer.
- Fixed `Filter::matches` treating an empty `is_in` list as unknown for a null
  attribute; it is false, as in SQL. Found by a new property test that checks
  `Filter::matches` against SQLite over thousands of random filters.
- Fixed relationship loads, many-to-many join hops and aggregates reading the
  related resource without tenant scoping: loading a relationship returned
  other tenants' related rows in full, and aggregates counted them. These reads
  are now scoped like a direct read of the related resource (and, like one,
  fail with `MissingTenant` when the context has no tenant).
- The domain now rejects a read whose rows do not all carry the read's tenant
  (`Error::DataLayer`), so a data layer that ignores the filter cannot leak rows
  across tenants.

## [0.1.1] — 2026-11-14

### Changed

- `ash-domain-macros` 0.1.1 builds on `syn` 3.
- Dependency updates: `futures` 0.3.34, `proc-macro2` 1.0.107, `thiserror` 2.0.21,
  `tokio` 1.54.1.

### Security

- Locked `tokio` 1.54.1 (RUSTSEC-2026-0386) and `event-listener` 5.4.2
  (RUSTSEC-2026-0221); replaced the yanked `chacha20` 0.10.1 with 0.10.2.

## [0.1.0] — 2026-10-03

First release.
