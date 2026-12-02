//! # ash-domain
//!
//! **Model your domain, derive the rest.**
//!
//! `ash-domain` is the core of a Rust application, built around **resources**.
//! Declare a [`Resource`] once, as a struct, together with its actions,
//! validations and access rules. Every create, read, update and delete then
//! runs through the same pipeline: authorization first, then your behaviour,
//! then storage.
//!
//! ```
//! use std::sync::Arc;
//!
//! use ash_domain::datalayer::memory::InMemoryDataLayer;
//! use ash_domain::{Context, Domain, Resource, filter, record};
//!
//! #[derive(Resource, Default, Debug)]
//! struct Todo {
//!     #[attribute(primary_key)]
//!     id: String,
//!     title: String,
//!     #[attribute(default = false)]
//!     done: bool,
//! }
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! // Authorization is default-deny; `permissive()` opts out for this example.
//! let domain = Domain::builder().register::<Todo>().permissive().build();
//! let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
//!
//! let todo = domain.create::<Todo>(&mut ctx, record! { title: "buy milk" }).await?;
//! assert!(!todo.done);
//!
//! let open: Vec<Todo> = domain.read::<Todo>(&ctx).filter(filter!(Todo: !done)).await?;
//! assert_eq!(open.len(), 1);
//! # Ok::<(), ash_domain::Error>(())
//! # }).unwrap();
//! ```
//!
//! The repository's `QUICKSTART.md` walks through a complete service step by
//! step, and `ARCHITECTURE.md` explains how the pipeline works.
//!
//! ## The pieces
//!
//! | Concept | What it is |
//! |---------|-----------|
//! | [`Resource`] | a domain entity — usually `#[derive(Resource)]` on a struct: attributes, relationships, actions |
//! | [`Domain`] | the registry and executor: [`create`](Domain::create), [`read`](Domain::read), [`update`](Domain::update), [`destroy`](Domain::destroy), [`run`](Domain::run); built with [`Domain::builder`] |
//! | [`Context`]`<B>` | one unit of work: the actor, the tenant, and a backend `B` that is usually a [`DataLayer`] |
//! | [`ActionDef`] / [`ActionKind`] | an action: `Read` / `Create` / `Update` / `Destroy` / `Generic` |
//! | pipeline steps | [`Preparation`] · [`Change`] · [`Validation`] · [`GenericHandler`], written as functions with [`#[change]`](macro@change) and friends |
//! | [`Filter`] / [`Query`] | which rows a read returns, in what order and how many; [`filter!`](macro@filter) checks one at compile time |
//! | [`Policy`] / [`PolicySet`] | authorization: default-deny, scoped to the domain, a resource, an action or an attribute |
//! | [`DataLayer`] | storage, with a reference [in-memory](datalayer::memory) implementation and a [conformance](datalayer::conformance) check |
//! | [`Extension`] / [`EventHandler`] / [`EventStager`] | hooks around actions, post-commit events, and the transactional outbox |
//!
//! ## Defaults that fail safe
//!
//! - **Authorization runs first and denies by default.** An action is
//!   forbidden unless a policy allows it, before any validation, hook or storage
//!   access. Running open takes an explicit `.permissive()`.
//! - **Nothing degrades silently.** Every read is bounded: one that would pass
//!   the row ceiling is refused, not truncated. A data layer that returns too
//!   many rows, or rows from another tenant, fails the read.
//! - **The core validates nothing on your behalf.** Presence, ranges and formats
//!   are [`Validation`]s you attach to actions, not attribute metadata.
//!
//! ## Features
//!
//! `derive` (on by default) provides the derive and attribute macros. The
//! shipped extensions (`fsm`, `audit`, `lock`), the `hlc` clock, the `sandbox`
//! test harness, `trace` instrumentation and the `flare` supervisor adapter are
//! all opt-in.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod action;
pub mod aggregate;
pub mod attribute;
pub mod clock;
pub mod context;
pub mod id;
#[cfg(feature = "sandbox")]
pub mod sandbox;
// Internal execution-trace instrumentation (macros used by the executor). Not
// public surface; emission is opt-out at compile time (the `trace` feature) and
// at runtime (`Domain::enable_tracing`).
pub mod datalayer;
pub mod domain;
pub mod error;
pub mod event;
pub mod extension;
pub mod filter;
pub mod lifecycle;
pub mod metrics;
pub mod policy;
pub mod publish;
mod trace;

// The ash-flare supervisor adapter — a `Worker` that owns a `Domain`'s serving
// lifetime and drives its orderly `close()` on shutdown. Behind the `flare`
// feature so the `ash-flare` dependency is opt-in.
#[cfg(feature = "flare")]
pub mod flare;
pub mod query;
pub mod query_type;
pub mod read;
pub mod resource;
pub mod schema;
pub mod value;

// Re-export `async_trait` so derived impls (e.g. `#[derive(TypedQuery)]`) and
// consumer trait impls can annotate with a version-matched `#[async_trait]`
// without adding their own skew-prone dependency.
pub use async_trait::async_trait;

// Re-export the ash-* crates that appear in the public API so callers can name
// their types without adding a skew-prone dependency of their own. Each rides
// its own feature — a default build links none of them.
#[cfg(feature = "fsm")]
pub use ash_fsm;
#[cfg(feature = "lock")]
pub use ash_lock;
#[cfg(feature = "audit")]
pub use ash_log;
#[cfg(feature = "hlc")]
pub use ash_time;

pub use action::{
    ActionDef, ActionInput, ActionKind, ActionOutcome, Change, Changeset, GenericHandler,
    Preparation, Validation,
};
pub use aggregate::{Aggregate, AggregateKind, Computed, Computer};
pub use attribute::{AttrType, Attribute};
#[cfg(feature = "hlc")]
pub use clock::AshTimeClock;
pub use clock::{Clock, SystemClock};
pub use context::{Context, ContextId, DomainContext, Extensions, FromRef, HandlerContext, Store};
pub use datalayer::{DataLayer, Transaction};
pub use domain::{
    DEFAULT_MAX_BATCH, DEFAULT_MAX_LOAD_DEPTH, DEFAULT_MAX_ROWS, Domain, DomainBuilder,
};
pub use error::{Error, Result};
pub use event::{DomainEvent, Emitter, EventHandler, EventStager};
pub use extension::Extension;
pub use filter::{CompareOp, Filter};
pub use id::{DefaultIdGenerator, IdGenerator};
pub use lifecycle::Closable;
pub use metrics::{MetricSample, Metrics, Outcome};
pub use policy::{
    Admit, AuthorizedOne, AuthorizedRead, Decision, Deny, Explanation, Policy, PolicyCheck,
    PolicyLevel, PolicyNode, PolicyRequest, PolicySet, PolicyVote, ReadReport, Redaction, Scope,
    ScopedPolicy, Target, policy_lambda,
};
pub use publish::{Job, JobQueue, Notification, Publisher};
pub use query::{Cursor, Query, SortDirection, SortKey};
pub use query_type::TypedQuery;
pub use read::{OffsetPage, Page, ReadRequest};
pub use resource::{
    Cardinality, Embeddable, Loaded, Relationship, Resource, ResourceHandle, TenantStrategy,
    Through,
};
pub use schema::DomainSchema;
pub use value::{FromRecord, FromValue, IntoRecord, Record, Value};

/// Derive macro for the [`Resource`] trait (requires the `derive` feature, on by
/// default). Declare a resource by annotating a struct's fields instead of
/// hand-writing the trait impl.
///
/// - Container: `#[resource(name = "...", table = "...", tenant = "<attr>",
///   tenant_layer, read_only, actions = path)]` (name defaults to the
///   lower-cased type; `table` sets the storage name; `tenant`/`tenant_layer`
///   opt into multitenancy; `read_only` emits a lone `read` action — the shape a
///   [`TypedQuery`] returns).
/// - Fields: `#[attribute(primary_key, version, default = <literal>, embed,
///   enumerate)]`; each
///   field's `AttrType` is a scalar carrying the field's own Rust type (inferred
///   automatically), or an embed. `primary_key` names the resource's key (no
///   attribute flag survives — it emits a `Resource::primary_key()` override).
///   The core runs no attribute validation — enforce presence/ranges/formats in
///   a [`Validation`] on the action. A default set of CRUD actions is generated.
/// - Relationships: `#[relationship(name = "...", has_many|belongs_to|has_one|
///   many_to_many, destination = "...", source = "...", destination_attr =
///   "...")]`, repeatable.
/// - Aggregates: `#[aggregate(count|sum|min|max|exists, name = "...",
///   relationship = "...", field = "...")]`, repeatable (`field` for
///   sum/min/max). Computed fields reference a `Computer` type, so they stay a
///   hand-written [`Resource::computed`] override.
/// - Actions: `#[action(<kind>, name = "...", …)]` (repeatable) declares an
///   action beyond the CRUD set — or, with a default's name (`"create"`, …),
///   replaces that default — together with what it runs:
///   `change = …` / `validate = …` for `create` and `update`, `prepare = …` for
///   `read`, `handler = …` for `generic` (kinds: `create` / `update` /
///   `destroy` / `read` / `generic`). Each value is an expression implementing
///   the step's trait, typically a function marked
///   [`#[change]`](macro@change) and friends; `change` / `validate` / `prepare`
///   are repeatable and run in order. A step on a kind that never runs it is a
///   compile error. Run a custom action with
///   `domain.run::<Note>(&mut ctx, "completed", ActionInput::update(id, params))`
///   (a custom read: `domain.read::<Note>(&ctx).action("recent")`).
/// - Anything more: `#[resource(actions = path)]` names a
///   `fn() -> Vec<ActionDef>` whose actions are appended.
///
/// A derived resource hands back **its own struct** — `#[derive(Resource)]` also
/// generates the [`FromRecord`]/[`IntoRecord`] conversions, so
/// `domain.create::<Note>(…)` returns a `Note`, not a `Record`:
///
/// ```
/// use std::sync::Arc;
/// use ash_domain::{Context, Domain, Record, Resource};
/// use ash_domain::datalayer::memory::InMemoryDataLayer;
///
/// #[derive(Resource, Default)]
/// #[resource(name = "note")]
/// struct Note {
///     #[attribute(primary_key)]
///     id: String,
///     title: String,
///     #[attribute(default = false)]
///     done: bool,
/// }
///
/// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// rt.block_on(async {
///     let domain = Domain::builder().register::<Note>().permissive().build();
///
///     let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
///     let created: Note = domain
///         .create::<Note>(&mut ctx, Record::from_iter([("title", "hi")]))
///         .await
///         .unwrap();
///     assert_eq!(created.done, false);       // default applied, typed field
///     assert!(!created.id.is_empty());       // primary key auto-generated
///
///     let all: Vec<Note> = domain.read::<Note>(&ctx).await.unwrap();
///     assert_eq!(all.len(), 1);
/// });
/// ```
///
/// The richer declarations — storage overrides, multitenancy, relationships, and
/// aggregates — are attributes too, so a `Post` scoped to an `org_id` tenant with
/// a `belongs_to` author and a mapped column reads:
///
/// ```
/// use ash_domain::{Resource, TenantStrategy, Cardinality, AggregateKind};
///
/// #[derive(Resource, Default)]
/// #[resource(name = "post", table = "posts", tenant = "org_id")]
/// #[relationship(name = "author", belongs_to, destination = "author",
///                source = "author_id", destination_attr = "id")]
/// #[aggregate(count, name = "comment_count", relationship = "comments")]
/// #[relationship(name = "comments", has_many, destination = "comment",
///                source = "id", destination_attr = "post_id")]
/// struct Post {
///     #[attribute(primary_key)]
///     id: String,
///     author_id: String,
///     org_id: String,
///     title: String,
/// }
///
/// assert_eq!(Post::table().as_deref(), Some("posts"));   // table override
/// assert_eq!(Post::tenant(), Some(TenantStrategy::Attribute("org_id".into())));
/// assert_eq!(Post::relationships().len(), 2);
/// assert_eq!(Post::aggregates()[0].kind, AggregateKind::Count);
/// // The primary-key name is emitted as a `primary_key()` override.
/// assert_eq!(Post::primary_key(), "id");
/// ```
///
#[cfg(feature = "derive")]
pub use ash_domain_macros::Resource;

/// Derive macro for the [`TypedQuery`] trait (requires the `derive` feature) —
/// the `impl` boilerplate for a typed query run through [`Domain::query`].
///
/// A typed query is an ordinary read whose result is a **custom resource** (a
/// projection or aggregation), run against the context's concrete backend. The
/// hand-written impl is pure plumbing — the associated result type, the backend
/// capability bound, and a one-line body dispatching to a backend method — so this
/// derive writes it from a single `#[query(...)]` attribute:
///
/// ```
/// use std::sync::Arc;
/// use ash_domain::{Context, DataLayer, Domain, PolicySet, Resource, Record, Result, Store, TypedQuery, Value};
/// use ash_domain::datalayer::memory::InMemoryDataLayer;
///
/// #[derive(Resource, Default)]
/// #[resource(name = "owner_stats", read_only)]
/// struct OwnerStats {
///     owner_id: String,
///     open_count: i64,
/// }
///
/// // The backend capability the query needs. The `run =` method takes the
/// // `&Context<B>` the generated `run` hands it.
/// #[ash_domain::async_trait]
/// trait TodoStats: Sized {
///     async fn owner_stats(&self, ctx: &Context<Self>) -> Result<Vec<Record>>;
/// }
///
/// // The whole `impl TypedQuery` from one attribute: which result resource,
/// // which backend-capability bound, and which method to call.
/// #[derive(TypedQuery)]
/// #[query(resource = OwnerStats, backend = TodoStats, run = owner_stats)]
/// struct StatsByOwner;
///
/// // A concrete backend that is both a `Store` and carries the capability.
/// #[derive(Clone)]
/// struct Backend(Arc<InMemoryDataLayer>);
/// impl Store for Backend {
///     fn layer(&self) -> &dyn DataLayer { &*self.0 }
/// }
/// #[ash_domain::async_trait]
/// impl TodoStats for Backend {
///     async fn owner_stats(&self, _ctx: &Context<Self>) -> Result<Vec<Record>> {
///         Ok(vec![Record::from_iter([
///             ("owner_id", Value::from("u-1")),
///             ("open_count", Value::Int(3)),
///         ])])
///     }
/// }
///
/// # let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// # rt.block_on(async {
/// let domain = Domain::builder().register::<OwnerStats>().permissive().build();
/// let ctx = Context::new(Backend(Arc::new(InMemoryDataLayer::new())));
///
/// let rows: Vec<OwnerStats> = domain.query(&ctx, StatsByOwner).await.unwrap();
/// assert_eq!(rows[0].open_count, 3);
/// # });
/// ```
///
/// `#[query(...)]` options: `resource = <Type>` (required, the result resource),
/// `run = <method>` (required, the backend method called as
/// `ctx.backend().<method>(ctx)`), `backend = <Trait>` (optional, repeatable —
/// extra bounds on `B` beyond [`Store`]), `action = "<name>"` (optional —
/// authorize under a specific named read action of the result resource), and
/// `tenant_aware` (optional bare flag — see below).
///
/// # Tenant-scoped queries
///
/// When the result [`resource`] is **tenant-scoped**, the domain refuses to run
/// the query unless it declares [`tenant_aware`](TypedQuery::tenant_aware) — a
/// promise that `run` filters by [`ctx.tenant()`](Context::tenant) itself (the
/// domain can't fold a predicate into a hand-shaped read). Add the bare
/// `tenant_aware` flag to the attribute to make that promise; the `run` method
/// must actually honour it. Without it, a tenant-scoped query fails with
/// [`Error::MissingTenant`].
///
/// ```
/// use std::sync::Arc;
/// use ash_domain::{Context, DataLayer, Domain, PolicySet, Resource, Record, Result, Store, TenantStrategy, TypedQuery, Value};
/// use ash_domain::datalayer::memory::InMemoryDataLayer;
///
/// // A tenant-scoped projection: it carries an `org_id` discriminator.
/// #[derive(Resource, Default)]
/// #[resource(name = "org_stats", tenant = "org_id", read_only)]
/// struct OrgStats {
///     org_id: String,
///     open_count: i64,
/// }
///
/// #[ash_domain::async_trait]
/// trait OrgReports: Sized {
///     async fn org_stats(&self, ctx: &Context<Self>) -> Result<Vec<Record>>;
/// }
///
/// // `tenant_aware` asserts `run` scopes by the tenant, so the guard admits it.
/// #[derive(TypedQuery)]
/// #[query(resource = OrgStats, backend = OrgReports, run = org_stats, tenant_aware)]
/// struct StatsByOrg;
///
/// #[derive(Clone)]
/// struct Backend(Arc<InMemoryDataLayer>);
/// impl Store for Backend {
///     fn layer(&self) -> &dyn DataLayer { &*self.0 }
/// }
/// #[ash_domain::async_trait]
/// impl OrgReports for Backend {
///     async fn org_stats(&self, ctx: &Context<Self>) -> Result<Vec<Record>> {
///         // A real impl filters by this; here we just echo it back.
///         let org = ctx.tenant().and_then(Value::as_str).unwrap_or("").to_string();
///         Ok(vec![Record::from_iter([
///             ("org_id", Value::from(org)),
///             ("open_count", Value::Int(2)),
///         ])])
///     }
/// }
///
/// # let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// # rt.block_on(async {
/// let domain = Domain::builder().register::<OrgStats>().permissive().build();
///
/// let mut ctx = Context::new(Backend(Arc::new(InMemoryDataLayer::new())));
/// ctx.set_tenant("acme");
/// let rows: Vec<OrgStats> = domain.query(&ctx, StatsByOrg).await.unwrap();
/// assert_eq!(rows[0].org_id, "acme");
/// # });
/// ```
#[cfg(feature = "derive")]
pub use ash_domain_macros::TypedQuery;

/// Derive macro for the [`Embeddable`] trait (requires the `derive` feature).
///
/// Declares a struct as an **embedded resource** — a structured value stored
/// inside another resource, with its own attributes but no name, actions, or
/// table. Uses the same `#[attribute(...)]` field options as
/// [`Resource`](macro@Resource); declare a field of the embeddable type on a
/// parent resource with `#[attribute(embed)]` (or `Vec<T>` for a repeated
/// embed):
///
/// ```
/// use ash_domain::{Embeddable, Resource};
///
/// #[derive(Embeddable, Default)]
/// struct Address {
///     city: String,
///     #[attribute(default = "US")]
///     country: String,
/// }
///
/// #[derive(Resource, Default)]
/// #[resource(name = "customer")]
/// struct Customer {
///     #[attribute(primary_key)]
///     id: String,
///     #[attribute(embed)]
///     address: Address,
/// }
///
/// // The embedded schema is carried inline on the parent attribute.
/// let attrs = Customer::attributes();
/// let address = attrs.into_iter().find(|a| a.name == "address").unwrap();
/// assert!(matches!(address.ty, ash_domain::attribute::AttrType::_Embed(_)));
/// ```
///
/// The parent round-trips as a typed struct: the embed reads back as a nested
/// `Address`, with its declared default applied by the write pipeline.
///
/// ```
/// # use std::sync::Arc;
/// # use ash_domain::{Embeddable, Resource, Context, Domain, Record, Value};
/// # use ash_domain::datalayer::memory::InMemoryDataLayer;
/// #[derive(Embeddable, Default, PartialEq, Debug)]
/// struct Address {
///     city: String,
///     #[attribute(default = "US")]
///     country: String,
/// }
///
/// #[derive(Resource, Default)]
/// #[resource(name = "customer")]
/// struct Customer {
///     #[attribute(primary_key)]
///     id: String,
///     #[attribute(embed)]
///     address: Address,
/// }
///
/// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// rt.block_on(async {
///     let domain = Domain::builder().register::<Customer>().permissive().build();
///     let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
///
///     // Build the embed as a nested map; omit `country` to prove the default.
///     let mut addr = Record::new();
///     addr.insert("city", "London");
///     let created: Customer = domain.create::<Customer>(&mut ctx, Record::from_iter([("address", Value::from(addr))])).await.unwrap();
///
///     assert_eq!(created.address, Address { city: "London".into(), country: "US".into() });
/// });
/// ```
#[cfg(feature = "derive")]
pub use ash_domain_macros::Embeddable;

/// Derive macro for the [`FromRecord`] trait (requires the `derive` feature).
///
/// [`#[derive(Resource)]`](macro@Resource) and
/// [`#[derive(Embeddable)]`](macro@Embeddable) already generate this conversion;
/// derive it on its own for a **plain data type** that isn't a resource — a read
/// projection or a generic action's typed output — so you can hydrate it from the
/// dynamic [`Record`] the pipeline flows. `Option<T>` fields are nullable,
/// integers are range-checked on the way in, and `#[attribute(embed)]` fields
/// round-trip through a nested type's `FromRecord`.
///
/// ```
/// use ash_domain::{FromRecord, Record, Value};
///
/// #[derive(FromRecord)]
/// struct AuthorRow {
///     id: i64,
///     name: String,
///     bio: Option<String>,
/// }
///
/// let rec = Record::from_iter([("id", Value::Int(7)), ("name", Value::from("Ada"))]);
/// let row = AuthorRow::from_record(&rec).unwrap();
/// assert_eq!((row.id, row.name.as_str(), row.bio), (7, "Ada", None));
/// ```
#[cfg(feature = "derive")]
pub use ash_domain_macros::FromRecord;

/// Derive macro for the [`IntoRecord`] trait (requires the `derive` feature).
///
/// [`#[derive(Resource)]`](macro@Resource) and
/// [`#[derive(Embeddable)]`](macro@Embeddable) already generate this conversion;
/// derive it on its own for a **typed action-params type**, so you can pass a
/// struct where the [`Domain`] write methods want `impl IntoRecord` instead of
/// hand-building a `Record::from_iter([...])`.
///
/// ```
/// use ash_domain::{IntoRecord, Value};
///
/// #[derive(IntoRecord)]
/// struct NewNote {
///     title: String,
///     done: bool,
/// }
///
/// // `into_record` is fallible (an out-of-`i64` integer field would error);
/// // for these string/bool fields it can only succeed.
/// let rec = NewNote { title: "hi".into(), done: false }.into_record().unwrap();
/// assert_eq!(rec.get("title"), Some(&Value::from("hi")));
/// assert_eq!(rec.get("done"), Some(&Value::Bool(false)));
/// ```
#[cfg(feature = "derive")]
pub use ash_domain_macros::IntoRecord;

/// Derive macro for a **string-backed enum field** (requires the `derive`
/// feature): generates [`FromValue`] and `From<Self> for Value` for a fieldless
/// enum, so a resource field can be a real Rust enum instead of a bare `String`.
///
/// Mark the field `#[attribute(enumerate)]` on the [`Resource`](macro@Resource)
/// and derive `ValueEnum` on its type. Each variant stores as its name
/// (lower-cased, or a `#[value(rename = "...")]` override); a string matching no
/// variant fails the read with [`Error::Serialization`], so an unknown value can
/// never enter a typed row.
///
/// ```
/// use ash_domain::{FromValue, Value, ValueEnum};
///
/// #[derive(ValueEnum, PartialEq, Debug)]
/// enum Status {
///     Open,
///     Done,
///     #[value(rename = "in_progress")]
///     InProgress,
/// }
///
/// assert_eq!(Value::from(Status::Open), Value::from("open"));
/// assert_eq!(Value::from(Status::InProgress), Value::from("in_progress"));
/// assert_eq!(Status::from_value(&Value::from("done")).unwrap(), Status::Done);
/// assert!(Status::from_value(&Value::from("nope")).is_err());
/// ```
#[cfg(feature = "derive")]
pub use ash_domain_macros::ValueEnum;

/// Write a pipeline step or policy as a plain function. Each attribute turns
/// the function into a unit struct of the same name implementing the matching
/// trait, so it can be named in `#[action(change = …)]` (and friends) or wrapped
/// in an `Arc` for [`ActionDef`] / [`ScopedPolicy`]:
///
/// | attribute        | signature                                                        | implements |
/// |------------------|------------------------------------------------------------------|------------|
/// | `#[change]`      | `async fn f(cs: &mut Changeset) -> Result<()>`                   | [`Change`] |
/// | `#[validation]`  | `async fn f(cs: &Changeset) -> Result<()>`                       | [`Validation`] |
/// | `#[preparation]` | `async fn f(query: &mut Query) -> Result<()>`                    | [`Preparation`] |
/// | `#[policy]`      | `fn f(req: &PolicyRequest) -> Decision`                          | [`Policy`] |
/// | `#[handler]`     | `async fn f(cs: &mut Changeset, ctx: &mut HandlerContext) -> Result<Value>` | [`GenericHandler`] |
/// | `#[computer]`    | `async fn f(row: &Record) -> Result<Value>`                      | [`Computer`] |
///
/// ```
/// use std::sync::Arc;
/// use ash_domain::action::Changeset;
/// use ash_domain::datalayer::memory::InMemoryDataLayer;
/// use ash_domain::{Context, Domain, Error, Record, Resource, Result, Value};
///
/// #[ash_domain::change]
/// async fn mark_done(cs: &mut Changeset) -> Result<()> {
///     cs.set_attribute("done", true);
///     Ok(())
/// }
///
/// #[ash_domain::validation]
/// async fn has_title(cs: &Changeset) -> Result<()> {
///     match cs.attribute("title").and_then(Value::as_str) {
///         Some(t) if !t.trim().is_empty() => Ok(()),
///         _ => Err(Error::invalid_field("title", "title must not be blank")),
///     }
/// }
///
/// #[derive(Resource, Default)]
/// #[action(create, name = "create", validate = has_title)]
/// #[action(update, name = "complete", change = mark_done)]
/// struct Todo {
///     #[attribute(primary_key)]
///     id: String,
///     title: String,
///     #[attribute(default = false)]
///     done: bool,
/// }
///
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let domain = Domain::builder().register::<Todo>().permissive().build();
/// let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
///
/// let blank = domain.create::<Todo>(&mut ctx, Record::from_iter([("title", " ")])).await;
/// assert!(blank.is_err());
///
/// let todo = domain.create::<Todo>(&mut ctx, Record::from_iter([("title", "ship")])).await?;
/// let done: Todo = domain
///     .run::<Todo>(&mut ctx, "complete", ash_domain::ActionInput::update(todo.id, Record::new()))
///     .await?
///     .into_data()?;
/// assert!(done.done);
/// # Ok::<(), ash_domain::Error>(())
/// # }).unwrap();
/// ```
#[cfg(feature = "derive")]
pub use ash_domain_macros::{change, computer, handler, policy, preparation, validation};

/// A [`Filter`] written as a Rust condition over a resource's fields, checked
/// at compile time.
///
/// `filter!(Type: condition)` takes a derived resource type and a condition
/// built from `field <op> value` comparisons (`==`, `!=`, `<`, `<=`, `>`,
/// `>=`), a bare boolean `field` (meaning `field == true`),
/// `field.is_in(values)`, `field.is_null()`, `&&`, `||`, `!` and parentheses.
/// Write `field.is_null()` rather than `field == None`, which the macro
/// rejects because a comparison with null never matches. `{ expr }` splices in any [`Filter`] expression, such as a
/// [`Filter::related`].
///
/// Every field must exist on the type, and every value must compare with the
/// field's type in plain Rust — a typo or a mismatched type is a compile
/// error, not a runtime [`Error::Invalid`].
///
/// ```
/// use ash_domain::{filter, Filter, Resource};
///
/// #[derive(Resource, Default)]
/// struct Todo {
///     #[attribute(primary_key)]
///     id: String,
///     title: String,
///     done: bool,
///     priority: i64,
///     owner: Option<String>,
/// }
///
/// let min = 3;
/// let f = filter!(Todo: !done && (priority >= min || owner.is_null()));
/// assert_eq!(
///     f,
///     Filter::eq("done", true).not().and(Filter::gte("priority", 3).or(Filter::is_null("owner")))
/// );
///
/// let f = filter!(Todo: title.is_in(["a", "b"]) && { Filter::related("tags", Filter::eq("name", "x")) });
/// # let _ = f;
/// ```
///
/// ```compile_fail
/// # use ash_domain::{filter, Resource};
/// # #[derive(Resource, Default)]
/// # struct Todo { #[attribute(primary_key)] id: String, done: bool }
/// let f = filter!(Todo: dnoe == false); // no such field
/// ```
///
/// ```compile_fail
/// # use ash_domain::{filter, Resource};
/// # #[derive(Resource, Default)]
/// # struct Todo { #[attribute(primary_key)] id: String, done: bool }
/// let f = filter!(Todo: done == "yes"); // a bool does not compare with a &str
/// ```
#[cfg(feature = "derive")]
pub use ash_domain_macros::filter;

/// An attribute name, checked at compile time against a resource type's fields
/// — for the places that take a name, such as sorting:
///
/// ```
/// # use ash_domain::{field, Query, Resource};
/// # #[derive(Resource, Default)]
/// # struct Todo { #[attribute(primary_key)] id: String, priority: i64 }
/// let q = Query::new("todo").sort_desc(field!(Todo: priority));
/// assert_eq!(q.sort[0].attribute, "priority");
/// ```
#[cfg(feature = "derive")]
pub use ash_domain_macros::field;

/// Compile-time guarantees of the derive and step attributes, checked as
/// `compile_fail` doctests.
///
/// A step on an action kind that never runs it is an error, not a no-op:
///
/// ```compile_fail
/// # use ash_domain::{Resource, Result, action::Changeset};
/// #[ash_domain::change]
/// async fn touch(cs: &mut Changeset) -> Result<()> { let _ = cs; Ok(()) }
///
/// #[derive(Resource, Default)]
/// #[action(destroy, name = "purge", change = touch)] // destroys run no changes
/// struct Note { #[attribute(primary_key)] id: String }
/// ```
///
/// ```compile_fail
/// # use ash_domain::{Resource, Result, Query};
/// #[ash_domain::preparation]
/// async fn scope(q: &mut Query) -> Result<()> { let _ = q; Ok(()) }
///
/// #[derive(Resource, Default)]
/// #[action(update, name = "touch", prepare = scope)] // preparations are for reads
/// struct Note { #[attribute(primary_key)] id: String }
/// ```
///
/// A generic action needs its handler:
///
/// ```compile_fail
/// # use ash_domain::Resource;
/// #[derive(Resource, Default)]
/// #[action(generic, name = "export")]
/// struct Note { #[attribute(primary_key)] id: String }
/// ```
///
/// A step function must have the step's signature:
///
/// ```compile_fail
/// # use ash_domain::{Result, action::Changeset};
/// #[ash_domain::change]
/// async fn two_args(cs: &mut Changeset, extra: u8) -> Result<()> { let _ = (cs, extra); Ok(()) }
/// ```
///
/// ```compile_fail
/// # use ash_domain::{Result, action::Changeset};
/// #[ash_domain::validation] // a validation borrows the changeset immutably
/// async fn mutates(cs: &mut Changeset) -> Result<()> { let _ = cs; Ok(()) }
/// ```
#[cfg(doctest)]
mod derive_compile_fail {}
