//! The [`Domain`] — the registry and executor that ties everything together.
//!
//! A domain holds the registered resources, the extensions and policy applied
//! to every action, and the clock used to stamp timestamps. It does *not* hold
//! storage: persistence lives in the [`Context`]'s backend, so whether a domain
//! action can run at all is decided by the context you pass it.
//!
//! Every action runs through **one entry point**,
//! [`run`](Domain::run): the resource is resolved by type, the
//! action by name, and the *shape* of the [`ActionInput`]
//! (params, an id, a query) selects create / read / update / destroy / generic. It
//! returns an [`ActionOutcome`] of raw
//! [`Record`]s, which you project into the resource's typed
//! [`Data`](crate::Resource::Data) with
//! [`ActionOutcome::into_data`](crate::ActionOutcome::into_data). The
//! `#[derive(Resource)]` typed helpers (`Note::create`, `read`, `get`, `update`,
//! `destroy`) wrap this call for the default CRUD actions.
//!
//! It drives each action through the uniform pipeline. **Authorization
//! runs first** on every path — nothing observable (extension hooks, lock
//! acquisition, validation reporting, storage) happens for a request the policy
//! set denies; only pure staging (the action's declared changes, defaults,
//! stamps) precedes it, so policies judge the changeset **as the caller staged
//! it** (an extension's `before_action`, which runs after the gate, may still
//! edit it — see the trust boundary below):
//!
//! ```text
//! create/update:  stage params → changes → defaults, timestamps & tenant
//!                 → authorize → extensions.before_action → run validations
//!                 → persist → extensions.after_action → event_handlers
//! read:           tenant scope → preparations → authorize
//!                 → extensions.before_read → data layer read
//!                 → extensions.after_read → attribute redaction
//!                 → (read_loaded: load rels, aggregates, computed fields —
//!                    all over the already-redacted rows)
//! destroy:        fetch & tenant-check → authorize → extensions.before_action
//!                 → delete → extensions.after_action → event_handlers
//! generic:        authorize → extensions.before_action → handler → event_handlers
//! batch create:   [per row: the whole create pipeline up to validations]
//!                 → persist all → [per row: after_action] → commit
//!                 → [per row: event_handlers]
//! ```
//!
//! The batch line is the same pipeline, not a shortcut through it: every row is
//! staged, authorized, gated field-by-field and validated on its own, and the
//! two passes are separate so **no row reaches the layer until every row has
//! been authorized** — one denied row persists none of the batch.
//!
//! Two consequences of that order are part of the contract. First, an
//! unauthorized caller learns nothing beyond `Forbidden` (validation validity is
//! never reported before the authorization gate). Second, extensions run *inside*
//! the authorization gate as **trusted, deployment-installed** code: they run
//! only for authorized actions (a denied request can never acquire locks, write
//! audit staging, or drive a state machine), but because they run after the gate,
//! a write extension's `before_action` may edit the changeset without
//! re-authorization, and a read extension's `after_read` sees rows *before*
//! attribute redaction. Policies gate the caller; extensions are trusted to
//! uphold the domain's rules from within. See
//! [`Extension`] for the full trust boundary.
//!
//! The domain runs **no** built-in attribute validation. Presence, ranges,
//! formats, and cross-field rules are all the consumer's job, expressed as
//! [`Validation`](crate::action::Validation)s registered on the write action
//! (run after `before_action`, before persist).
//!
//! [`run`](Domain::run) is generic over the context backend
//! and requires it to be a [`Store`] — every action kind, including a generic one,
//! is driven with the context's persistence backend available.
//!
//! A domain is built with [`Domain::builder`].

use std::collections::HashMap;
use std::sync::Arc;

use crate::action::{ActionDef, ActionInput, ActionKind, ActionOutcome};
use crate::clock::Clock;
use crate::context::{Context, DomainContext, Store};
use crate::error::{Error, Result};
use crate::event::Emitter;
use crate::extension::Extension;
use crate::id::IdGenerator;
use crate::policy::PolicySet;
use crate::query::Query;
use crate::resource::{ErasedResource, Resource};
use crate::trace::{Instrument, trace_span};
use crate::value::{IntoRecord, Record, Value};

/// The registry + executor for a set of resources.
#[derive(Clone)]
pub struct Domain {
    resources: Arc<HashMap<String, Arc<dyn ErasedResource>>>,
    extensions: Arc<Vec<Arc<dyn Extension>>>,
    emitter: Emitter,
    /// Each resource's declared actions, built once so a call doesn't rebuild
    /// `Resource::actions()` (and every step it allocates).
    actions: Arc<HashMap<String, Vec<ActionDef>>>,
    stagers: Arc<Vec<Arc<dyn crate::event::EventStager>>>,
    policies: Arc<PolicySet>,
    clock: Arc<dyn Clock>,
    id_generator: Arc<dyn IdGenerator>,
    /// Optional per-action metrics sink. `None` (the default) means no observation
    /// happens at all — the domain skips the call entirely. See [`crate::metrics`].
    metrics: Option<Arc<dyn crate::metrics::Metrics>>,
    /// The row ceiling applied to a read that carries no
    /// [`Query::limit`](crate::Query::limit) of its own. `None` is the explicit
    /// unbounded opt-out. See [`DomainConfig::max_rows`].
    max_rows: Option<std::num::NonZeroU32>,
    /// The most rows one batch create may carry. See
    /// [`DomainConfig::max_batch`].
    max_batch: std::num::NonZeroU32,
    /// How deep a nested relationship load may go. See
    /// [`DomainConfig::max_load_depth`].
    max_load_depth: std::num::NonZeroU32,
    domain_context: Arc<DomainContext>,
    /// Runtime on/off gate for execution-trace emission (see
    /// [`enable_tracing`](Domain::enable_tracing)). Shared across clones and
    /// starts **off**. Independent of the `trace` cargo feature: without that
    /// feature the instrumentation is compiled out entirely and this flag is
    /// simply never read.
    trace_gate: crate::trace::TraceGate,
    /// Shutdown gate: once flipped by [`begin_close`](Domain::begin_close) /
    /// [`close`](Domain::close), every new [`run`](Domain::run)
    /// fails fast with [`Error::Closing`] before doing anything observable. Shared
    /// across clones (like `trace_gate`) and starts **off**. See
    /// [`crate::lifecycle`].
    close_gate: crate::lifecycle::CloseGate,
}

mod authorize;
mod config;
mod read;
mod registry;
mod tenant;
mod typed_query;
mod write;

pub(crate) use config::DomainConfig;
pub use config::{DEFAULT_MAX_BATCH, DEFAULT_MAX_LOAD_DEPTH, DEFAULT_MAX_ROWS, DomainBuilder};

use registry::{validate_policies, validate_resources};

impl Domain {
    /// Build a domain, panicking on an invalid configuration. Crate-internal:
    /// [`DomainBuilder::build`] is the public door.
    pub(crate) fn new(config: DomainConfig, domain_context: DomainContext) -> Self {
        Self::try_new(config, domain_context)
            .unwrap_or_else(|e| panic!("invalid domain configuration: {e}"))
    }

    /// Build a domain, validating the whole registry first. Crate-internal:
    /// [`DomainBuilder::try_build`] is the public door.
    pub(crate) fn try_new(config: DomainConfig, mut domain_context: DomainContext) -> Result<Self> {
        let mut resources: HashMap<String, Arc<dyn ErasedResource>> = HashMap::new();
        for resource in config.resources {
            let name = resource.name().to_string();
            if resources.insert(name.clone(), resource).is_some() {
                return Err(Error::invalid(format!("duplicate resource `{name}`")));
            }
        }
        validate_resources(&resources)?;
        let actions = resources
            .iter()
            .map(|(name, r)| (name.clone(), r.actions()))
            .collect();
        validate_policies(&resources, &config.policies)?;

        // The out-of-band emitter fans out to the same registered handlers as the
        // commit path, over the same clock. Register it into the shared context so
        // any code reaching the `DomainContext` (a `HandlerContext`, or service
        // code via `domain_context()`) can emit — `ctx.client::<Emitter>()`.
        let event_handlers = Arc::new(config.event_handlers);
        let emitter = Emitter::new(event_handlers, config.clock.clone());
        domain_context.insert(emitter.clone());

        Ok(Domain {
            resources: Arc::new(resources),
            extensions: Arc::new(config.extensions),
            emitter,
            actions: Arc::new(actions),
            stagers: Arc::new(config.event_stagers),
            policies: Arc::new(config.policies),
            clock: config.clock,
            id_generator: config.id_generator,
            metrics: config.metrics,
            max_rows: config.max_rows,
            max_batch: config.max_batch,
            max_load_depth: config.max_load_depth,
            domain_context: Arc::new(domain_context),
            // Tracing starts off — an instrumented build stays silent until the
            // consumer calls `enable_tracing`.
            trace_gate: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            // Open for business — the close gate starts off; `begin_close`/`close`
            // flips it.
            close_gate: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }

    /// Start building a domain. See [`DomainBuilder`] for every setting.
    ///
    /// ```
    /// # use ash_domain::{Domain, Resource, Attribute, ActionDef, Record};
    /// # struct Todo;
    /// # impl Resource for Todo {
    /// #     const NAME: &'static str = "todo";
    /// #     type Data = Record;
    /// #     fn attributes() -> Vec<Attribute> { vec![Attribute::scalar::<String>("id")] }
    /// #     fn actions() -> Vec<ActionDef> { vec![ActionDef::create("create")] }
    /// # }
    /// let domain = Domain::builder()
    ///     .register::<Todo>()
    ///     .permissive() // opt out of default-deny for a demo / trusted service
    ///     .build();
    /// ```
    pub fn builder() -> DomainBuilder {
        DomainBuilder::new()
    }

    /// The row ceiling applied to unbounded reads, if any.
    pub(crate) fn max_rows(&self) -> Option<std::num::NonZeroU32> {
        self.max_rows
    }

    /// Turn **execution-trace emission on** for this domain (and every clone of
    /// it — the gate is shared).
    ///
    /// The domain is instrumented with `tracing` spans and events — one span
    /// per action, an event per pipeline stage (`staged`, `authorized` /
    /// `denied`, `before_action`, `persisted`, `after_action`, and the read /
    /// generic analogues). This method flips the **runtime gate** that decides
    /// whether those fire; it starts off, so nothing is emitted until you call
    /// this.
    ///
    /// Two things it deliberately does **not** do:
    ///
    /// - It does **not** choose where the trace goes. The domain only *emits*;
    ///   you decide the sink by installing a `tracing` subscriber in your process
    ///   (`tracing_subscriber::fmt::init()` for stdout, an OpenTelemetry layer, a
    ///   file — anything). With the gate on but no subscriber installed, emission
    ///   is a near-free no-op.
    /// - It does **not** enable instrumentation that was compiled out. The
    ///   spans/events exist only when `ash-domain` is built with the `trace`
    ///   cargo feature. Without that feature this method still exists and flips
    ///   the flag, but there is nothing to emit — so on a default build it is
    ///   effectively inert. Enable the feature to get a trace, then call this to
    ///   turn it on.
    ///
    /// Off by default, gated at runtime, sink chosen by the caller: an
    /// opt-out-by-default execution trace.
    pub fn enable_tracing(&self) {
        self.trace_gate
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Turn execution-trace emission **off** for this domain (and its clones).
    /// The inverse of [`enable_tracing`](Domain::enable_tracing); safe to call at
    /// any time from any thread.
    pub fn disable_tracing(&self) {
        self.trace_gate
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether execution-trace emission is currently on. Note this reflects only
    /// the runtime gate — on a build without the `trace` feature the
    /// instrumentation is compiled out regardless of what this returns.
    pub fn tracing_enabled(&self) -> bool {
        self.trace_gate.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Flip the **close gate**: stop accepting new work, without touching clients.
    ///
    /// After this, every new [`run`](Domain::run) call fails
    /// fast with [`Error::Closing`] *before* it does anything observable (no
    /// staging, no authorization, no storage). Work another task has *already*
    /// entered is not interrupted — the gate is checked at the entry, so this is a
    /// cooperative "no new work" signal, not a forced halt. Shared across every
    /// clone of the domain, and **idempotent**.
    ///
    /// This is the cheap half of shutdown. Use it to quiesce a domain while other
    /// tasks drain, then call [`close`](Domain::close) to release clients. Calling
    /// `close` directly does this first, so you rarely need `begin_close` alone.
    /// There is deliberately no reopen: a domain that has begun closing is done —
    /// build a fresh one to serve again.
    pub fn begin_close(&self) {
        self.close_gate
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether the domain has begun closing (the [close gate](Domain::begin_close)
    /// is flipped). Reflected across every clone. Cheap — a single relaxed load.
    pub fn is_closing(&self) -> bool {
        crate::lifecycle::is_closing(&self.close_gate)
    }

    /// **Orderly shutdown.** Flip the close gate (as
    /// [`begin_close`](Domain::begin_close)), then shut down every registered
    /// [`Closable`](crate::lifecycle::Closable) client in **reverse** registration
    /// order (last registered, first closed — the usual teardown order), returning
    /// once they have all returned.
    ///
    /// # What it does and does not guarantee
    ///
    /// - **New work is refused** the instant this begins: no action started after
    ///   the gate flips runs. Work already in flight in another task is *not*
    ///   interrupted — quiesce those callers yourself (or supervise the domain
    ///   with a [`DomainWorker`](crate::flare::DomainWorker), which does the
    ///   bounded wait) before calling this.
    /// - **Every client is closed even if one fails.** A [`Closable::close`](crate::Closable::close) that
    ///   returns `Err` does not stop the rest; all errors are collected and the
    ///   **first** is returned (with a count), so a failed teardown is visible but
    ///   never strands the other clients.
    /// - **Events are not flushed.** A committed action's
    ///   [`DomainEvent`](crate::event::DomainEvent) is delivered best-effort,
    ///   in-process, un-retried — close does not drain or flush events a handler
    ///   had not yet pushed to an external sink. **Those may be lost.** Durable
    ///   egress (an outbox, an idempotent consumer) is the consumer's job on the
    ///   normal event path, and close changes nothing about that. Account for it.
    ///
    /// Idempotent: a second `close` re-flips the (already-flipped) gate and
    /// re-drives the clients, which are contracted to tolerate it.
    pub async fn close(&self) -> Result<()> {
        self.begin_close();

        let closables = self.domain_context.closables();
        let mut first_err: Option<Error> = None;
        let mut error_count: usize = 0;
        // Reverse registration order: the last client registered is torn down
        // first, matching conventional resource teardown.
        for closable in closables.iter().rev() {
            if let Err(e) = closable.close().await {
                error_count += 1;
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }

        match first_err {
            None => Ok(()),
            Some(Error::DataLayer { message, source }) if error_count == 1 => {
                Err(Error::DataLayer { message, source })
            }
            Some(first) => {
                debug_assert!(error_count >= 1, "first_err set implies at least one error");
                // Preserve the first failure's meaning while noting the fan-out.
                Err(Error::data_layer(format!(
                    "{error_count} client(s) failed to close; first: {first}"
                )))
            }
        }
    }

    /// The domain's shared-client bag. Handlers usually reach clients via
    /// [`HandlerContext::client`](crate::HandlerContext::client) instead of this.
    pub fn domain_context(&self) -> &DomainContext {
        &self.domain_context
    }

    /// The domain's [`Emitter`] — the handle for emitting [`DomainEvent`](crate::DomainEvent)s **out
    /// of band** (from anywhere, not only the commit path). It fans out to the
    /// same registered [`EventHandler`](crate::EventHandler)s.
    ///
    /// The same emitter is also registered in the
    /// [`DomainContext`], so a generic action's
    /// [`HandlerContext`](crate::HandlerContext) reaches it with
    /// `ctx.client::<Emitter>()`. Use this accessor from service code that holds
    /// the [`Domain`]. Cloneable and cheap. See [`Emitter`] for the "these are not
    /// commit facts" caveat.
    pub fn emitter(&self) -> &Emitter {
        &self.emitter
    }

    /// Introspect a registered resource by name (its erased schema).
    pub fn resource(&self, name: &str) -> Option<&Arc<dyn ErasedResource>> {
        self.resources.get(name)
    }

    /// The names of every registered resource, sorted — the entry point for
    /// walking the validated registry (docs generation, an admin UI). Pair each
    /// with [`resource`](Domain::resource) for its erased schema and
    /// [`policy_tree`](Domain::policy_tree) for its policies.
    pub fn resource_names(&self) -> Vec<&str> {
        let mut names: Vec<&str> = self.resources.keys().map(String::as_str).collect();
        names.sort_unstable();
        names
    }

    fn ensure_registered(&self, name: &str) -> Result<()> {
        if self.resources.contains_key(name) {
            Ok(())
        } else {
            Err(Error::UnknownResource(name.to_string()))
        }
    }

    /// Create a record of `R` through its create action (the first one `R`
    /// declares), returning the typed row.
    ///
    /// ```
    /// # use ash_domain::{Domain, Context, Resource, Attribute, ActionDef, Record};
    /// # use ash_domain::datalayer::memory::InMemoryDataLayer;
    /// # use std::sync::Arc;
    /// # struct Todo;
    /// # impl Resource for Todo {
    /// #     const NAME: &'static str = "todo";
    /// #     type Data = Record;
    /// #     fn attributes() -> Vec<Attribute> {
    /// #         vec![Attribute::scalar::<String>("id"), Attribute::scalar::<String>("message")]
    /// #     }
    /// #     fn actions() -> Vec<ActionDef> {
    /// #         vec![ActionDef::create("create"), ActionDef::read("read"), ActionDef::destroy("destroy")]
    /// #     }
    /// # }
    /// # async fn run() -> ash_domain::Result<()> {
    /// let domain = Domain::builder().register::<Todo>().permissive().build();
    /// let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
    ///
    /// let made = domain.create::<Todo>(&mut ctx, Record::from_iter([("message", "buy milk")])).await?;
    /// let id = made.get("id").cloned().unwrap();
    /// let got = domain.read::<Todo>(&ctx).get(id.clone()).await?;
    /// domain.destroy::<Todo>(&mut ctx, id).await?;
    /// # let _ = got;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create<R: Resource>(
        &self,
        ctx: &mut Context<impl Store>,
        input: impl IntoRecord,
    ) -> Result<R::Data> {
        let action = self.default_action::<R>(ActionKind::Create)?;
        self.run::<R>(ctx, &action, ActionInput::create(input.into_record()?))
            .await?
            .into_data()
    }

    /// Create several records of `R` in one batch through its create action.
    ///
    /// Each row is staged, authorized and validated on its own; only the
    /// persist is batched, and nothing is written until every row has passed.
    pub async fn create_many<R: Resource>(
        &self,
        ctx: &mut Context<impl Store>,
        rows: impl IntoIterator<Item = impl IntoRecord>,
    ) -> Result<Vec<R::Data>> {
        let action = self.default_action::<R>(ActionKind::Create)?;
        let rows = rows
            .into_iter()
            .map(IntoRecord::into_record)
            .collect::<Result<Vec<_>>>()?;
        self.run::<R>(ctx, &action, ActionInput::create_many(rows))
            .await?
            .into_data_vec()
    }

    /// Update the record `id` of `R` through its update action (the first one
    /// `R` declares), returning the typed row.
    pub async fn update<R: Resource>(
        &self,
        ctx: &mut Context<impl Store>,
        id: impl Into<Value>,
        input: impl IntoRecord,
    ) -> Result<R::Data> {
        let action = self.default_action::<R>(ActionKind::Update)?;
        self.run::<R>(ctx, &action, ActionInput::update(id, input.into_record()?))
            .await?
            .into_data()
    }

    /// Destroy the record `id` of `R` through its destroy action (the first one
    /// `R` declares).
    pub async fn destroy<R: Resource>(
        &self,
        ctx: &mut Context<impl Store>,
        id: impl Into<Value>,
    ) -> Result<()> {
        let action = self.default_action::<R>(ActionKind::Destroy)?;
        self.run::<R>(ctx, &action, ActionInput::destroy(id))
            .await?;
        Ok(())
    }

    /// Run an action of `R` by name — any kind, including custom actions.
    ///
    /// [`create`](Domain::create), [`update`](Domain::update),
    /// [`destroy`](Domain::destroy) and [`read`](Domain::read) are typed
    /// shortcuts over this for a resource's default actions; reach for `run`
    /// for a named action (`"complete"`, `"archive"`) or a generic one.
    ///
    /// The action's declared [`ActionKind`] selects the operation, and `input`
    /// must have the matching shape — input of any other shape is rejected with
    /// [`Error::Invalid`] before anything runs:
    ///
    /// | Action kind | Input                                       |
    /// |-------------|---------------------------------------------|
    /// | `Create`    | [`ActionInput::create`] / [`ActionInput::create_many`] |
    /// | `Update`    | [`ActionInput::update`] (params + id)       |
    /// | `Destroy`   | [`ActionInput::destroy`] (id)               |
    /// | `Read`      | [`ActionInput::read`] (query)               |
    /// | `Generic`   | [`ActionInput::generic`] (params)           |
    ///
    /// The result is an [`ActionOutcome`] carrying raw [`Record`]s (a write yields
    /// one, a read many, a generic a [`Value`], a destroy nothing). Project it into
    /// a typed [`Data`](crate::Resource::Data) with
    /// [`ActionOutcome::into_data`] / [`into_data_vec`](ActionOutcome::into_data_vec)
    /// when you want typing.
    ///
    /// **Authorization runs first on every path** — a denied caller sees
    /// `Forbidden` before any extension hook, lock, validation, or storage
    /// access, exactly as documented at the module level.
    ///
    /// A read through this path resolves no relationship loads or derived
    /// values: a query carrying `load`/`aggregates`/`computed` is **rejected**
    /// with [`Error::Invalid`] (never silently dropped) — build the input with
    /// [`Filter`](crate::Filter), which cannot carry them, and use
    /// [`Domain::read`] when you want them resolved. A generic handler always receives the context's
    /// [`Store`] as `Some`.
    pub async fn run<R: Resource>(
        &self,
        ctx: &mut Context<impl Store>,
        action: &str,
        input: ActionInput,
    ) -> Result<ActionOutcome> {
        // Shutdown gate, checked first — before staging, authorization, or any
        // storage access. A closing domain refuses new work with `Closing`, a
        // lifecycle signal (not a fault, not a denial), having observed nothing.
        if self.is_closing() {
            return Err(Error::Closing(R::NAME.to_string()));
        }
        self.ensure_registered(R::NAME)?;
        let def = find_action_any(self.actions_of(R::NAME), R::NAME, action)?;

        // Root span for the whole action; each pipeline stage below emits an
        // event that nests inside it. Fields are structure only (names + kind),
        // never attribute values — see `crate::trace`.
        let span = trace_span!(
            &self.trace_gate,
            "action",
            resource = R::NAME,
            action = action,
            kind = ?def.kind
        );

        // Time the pipeline only when a metrics sink is registered; otherwise this
        // is `None` and no clock is read (metrics are truly zero-cost when unset).
        let started = self.metrics.as_ref().map(|_| std::time::Instant::now());
        let kind = def.kind;

        let result = self
            .dispatch_action::<R>(ctx, action, def, input)
            .instrument(span)
            .await;

        // One sample per action, classified by how it finished. Emitted after the
        // pipeline so a metrics failure can never affect the result.
        if let (Some(metrics), Some(started)) = (self.metrics.as_ref(), started) {
            let outcome = match &result {
                Ok(_) => crate::metrics::Outcome::Committed,
                Err(Error::Forbidden(_) | Error::PolicyError(_)) => crate::metrics::Outcome::Denied,
                Err(_) => crate::metrics::Outcome::Errored,
            };
            metrics.record(crate::metrics::MetricSample {
                resource: R::NAME,
                action,
                kind,
                outcome,
                duration: started.elapsed(),
            });
        }
        result
    }

    /// The pipeline dispatch for [`run`](Domain::run), split
    /// out so the entry point can wrap it with timing/metrics on every exit path.
    async fn dispatch_action<R: Resource>(
        &self,
        ctx: &mut Context<impl Store>,
        action: &str,
        def: ActionDef,
        input: ActionInput,
    ) -> Result<ActionOutcome> {
        match (def.kind, input) {
            // ── create ──────────────────────────────────────────────────────
            (ActionKind::Create, ActionInput::Params { id: None, params }) => {
                let record = self.exec_create::<R>(ctx, &def, params).await?;
                Ok(ActionOutcome::Record(record))
            }
            // ── batch create ────────────────────────────────────────────────
            (ActionKind::Create, ActionInput::Batch { rows }) => {
                let records = self.exec_create_many::<R>(ctx, &def, rows).await?;
                Ok(ActionOutcome::Records(records))
            }
            (ActionKind::Create, _) => Err(Error::invalid(format!(
                "create action `{action}` takes params with no id; use ActionInput::create \
                 or ActionInput::create_many"
            ))),
            // ── update ──────────────────────────────────────────────────────
            (
                ActionKind::Update,
                ActionInput::Params {
                    id: Some(id),
                    params,
                },
            ) => {
                let record = self.exec_update::<R>(ctx, &def, id, params).await?;
                Ok(ActionOutcome::Record(record))
            }
            (ActionKind::Update, _) => Err(Error::invalid(format!(
                "update action `{action}` takes an id and params; use ActionInput::update"
            ))),
            // ── destroy ─────────────────────────────────────────────────────
            (ActionKind::Destroy, ActionInput::Empty { id: Some(id) }) => {
                self.exec_destroy::<R>(ctx, &def, id).await?;
                Ok(ActionOutcome::Unit)
            }
            (ActionKind::Destroy, _) => Err(Error::invalid(format!(
                "destroy action `{action}` takes only an id; use ActionInput::destroy"
            ))),
            // ── read ────────────────────────────────────────────────────────
            (ActionKind::Read, ActionInput::Query(query)) => {
                // This path resolves no relationship loads or derived values;
                // dropping such a request silently would be exactly the silent
                // degradation the crate forbids — reject it loudly instead.
                reject_unresolved_read_requests(action, &query)?;
                let (records, _, _) = self.read_records::<R>(ctx, action, *query).await?;
                Ok(ActionOutcome::Records(records))
            }
            (ActionKind::Read, _) => Err(Error::invalid(format!(
                "read action `{action}` takes a query; use ActionInput::read"
            ))),
            // ── generic ─────────────────────────────────────────────────────
            (ActionKind::Generic, input) => {
                let params = match input {
                    ActionInput::Params { id: None, params } => params,
                    ActionInput::Empty { id: None } => Record::new(),
                    ActionInput::Params { id: Some(_), .. }
                    | ActionInput::Empty { id: Some(_) } => {
                        return Err(Error::invalid(format!(
                            "generic action `{action}` does not take an id"
                        )));
                    }
                    ActionInput::Query(_) => {
                        return Err(Error::invalid(format!(
                            "generic action `{action}` takes params, not a query"
                        )));
                    }
                    ActionInput::Batch { .. } => {
                        return Err(Error::invalid(format!(
                            "generic action `{action}` takes one param bag, not a batch"
                        )));
                    }
                };
                let value = self.exec_generic::<R>(ctx, action, params).await?;
                Ok(ActionOutcome::Value(value))
            }
        }
    }
}

/// The name of the first action of `kind` that `R` declares — the action the
/// typed verbs ([`Domain::create`] and friends) run.
impl Domain {
    fn default_action<R: Resource>(&self, kind: ActionKind) -> Result<String> {
        self.actions_of(R::NAME)
            .iter()
            .find(|a| a.kind == kind)
            .map(|a| a.name.clone())
            .ok_or_else(|| Error::UnknownAction {
                resource: R::NAME.to_string(),
                action: kind.as_str().to_string(),
            })
    }

    /// The actions `resource` declares (empty for an unregistered resource,
    /// which callers reject separately).
    pub(super) fn actions_of(&self, resource: &str) -> &[ActionDef] {
        self.actions.get(resource).map_or(&[], Vec::as_slice)
    }
}

/// Find an action by name and kind in a resource's declared actions.
fn find_action(
    actions: &[ActionDef],
    resource: &str,
    name: &str,
    kind: ActionKind,
) -> Result<ActionDef> {
    actions
        .iter()
        .find(|a| a.name == name && a.kind == kind)
        .cloned()
        .ok_or_else(|| Error::UnknownAction {
            resource: resource.to_string(),
            action: name.to_string(),
        })
}

/// Reject a read whose query carries requests this path cannot resolve —
/// `load`, `aggregates`, or `computed` are only honored by the paths built for
/// them ([`Domain::read`] / [`Domain::read_loaded`]). Erroring here keeps the
/// contract loud: an unresolvable request fails, it is never silently dropped.
fn reject_unresolved_read_requests(action: &str, query: &Query) -> Result<()> {
    if query.load.is_empty() && query.aggregate_names.is_empty() && query.computed.is_empty() {
        return Ok(());
    }
    Err(Error::invalid(format!(
        "read action `{action}`: this path does not resolve `load`/`aggregates`/`computed`; \
         use `Domain::read` (or `read_loaded`) for relationship loads and derived values"
    )))
}

/// Find an action by name regardless of kind — the caller then dispatches on the
/// returned [`ActionKind`]. Used by [`Domain::run`], the single entry
/// point that serves every kind.
fn find_action_any(actions: &[ActionDef], resource: &str, name: &str) -> Result<ActionDef> {
    actions
        .iter()
        .find(|a| a.name == name)
        .cloned()
        .ok_or_else(|| Error::UnknownAction {
            resource: resource.to_string(),
            action: name.to_string(),
        })
}

#[cfg(test)]
mod tests;
