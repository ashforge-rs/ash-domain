//! Building a domain: [`DomainBuilder`].

use std::num::NonZeroU32;
use std::sync::Arc;

use crate::clock::{Clock, SystemClock};
use crate::context::DomainContext;
use crate::error::Result;
use crate::event::EventHandler;
use crate::extension::Extension;
use crate::id::{DefaultIdGenerator, IdGenerator};
use crate::policy::PolicySet;
use crate::resource::{ErasedResource, Resource};

use super::Domain;

/// The default ceiling on rows a single read may return when the caller sets no
/// [`Query::limit`](crate::Query::limit): 10,000.
///
/// Not a tuned number — a bound. It is high enough that no ordinary page or
/// relationship load approaches it, and low enough that a read which *would*
/// have pulled a whole table is refused
/// ([`Error::Unsupported`](crate::Error::Unsupported)) instead of quietly
/// loading it into memory. Raise it with [`DomainBuilder::max_rows`], or remove
/// it with [`DomainBuilder::unbounded_rows`].
pub const DEFAULT_MAX_ROWS: NonZeroU32 = match NonZeroU32::new(10_000) {
    Some(n) => n,
    None => unreachable!(),
};

/// The default ceiling on rows in one batch create: 1,000.
///
/// A batch is caller-supplied and already in memory, so the bound here is on the
/// work the domain will do in one uninterruptible pass — staging, authorizing
/// and validating every row before any of them is persisted. Change it with
/// [`DomainBuilder::max_batch`]; there is deliberately no unbounded opt-out,
/// because an unbounded batch has no upper bound on how long a caller holds the
/// pipeline (and, under a transaction, the write lock).
pub const DEFAULT_MAX_BATCH: NonZeroU32 = match NonZeroU32::new(1_000) {
    Some(n) => n,
    None => unreachable!(),
};

/// The default ceiling on how deep a nested relationship load may go: 4.
///
/// A load path is caller-shaped (`"comments.author.posts"`), and each level is
/// another round of reads against the layer, fanning out over the rows the level
/// above returned. Without a ceiling a single request can walk the relationship
/// graph as far as the caller cares to type — including around a cycle — so this
/// is the same kind of bound as [`DEFAULT_MAX_ROWS`], on depth instead of width.
///
/// Four is deep enough for the shapes real APIs ask for (`order.customer.address`
/// is three) and shallow enough that a pathological path is refused rather than
/// served. Change it with [`DomainBuilder::max_load_depth`]; there is
/// deliberately no unbounded opt-out, because the cost of a deep load is
/// multiplicative in a way a row bound cannot cap.
pub const DEFAULT_MAX_LOAD_DEPTH: NonZeroU32 = match NonZeroU32::new(4) {
    Some(n) => n,
    None => unreachable!(),
};

/// What a [`DomainBuilder`] fills in. Crate-internal: the builder is the one
/// way to construct a domain.
pub(crate) struct DomainConfig {
    /// The registered resources.
    pub(crate) resources: Vec<Arc<dyn ErasedResource>>,
    /// Extensions applied to every action.
    pub(crate) extensions: Vec<Arc<dyn Extension>>,
    /// [`EventHandler`]s handed the [`DomainEvent`](crate::DomainEvent) produced after every
    /// committed action (default: none). This is the hook pub/sub, audit
    /// persistence, job-enqueue-on-write, and webhook fan-out build on: a
    /// handler decides what each event becomes.
    pub(crate) event_handlers: Vec<Arc<dyn EventHandler>>,
    /// Stagers run inside the write transaction, before the commit.
    pub(crate) event_stagers: Vec<Arc<dyn crate::event::EventStager>>,
    /// The authorization policies, each tagged with the [`Scope`](crate::Scope)
    /// at which it applies. Default: empty and **default-deny** — every
    /// operation is forbidden until a policy allows it (or the set is built with
    /// [`PolicySet::permissive`]). See [`PolicySet`].
    pub(crate) policies: PolicySet,
    /// The clock used to stamp timestamps (default: [`SystemClock`]).
    pub(crate) clock: Arc<dyn Clock>,
    /// The generator that mints a primary key when a `create` omits one
    /// (default: [`DefaultIdGenerator`], a UUIDv4). Swap it to control key
    /// generation — e.g. a seeded/deterministic generator.
    pub(crate) id_generator: Arc<dyn IdGenerator>,
    /// The ceiling on how many rows a single read may return when the caller set
    /// no [`Query::limit`](crate::Query::limit) of its own — default
    /// [`DEFAULT_MAX_ROWS`].
    ///
    /// A read is bounded whether or not the caller thought about it: the domain
    /// hands the layer this bound, and a result set that exceeds it is
    /// **refused** with [`Error::Unsupported`](crate::Error::Unsupported), never
    /// silently truncated — the caller learns their read was unbounded instead of
    /// receiving a quietly partial answer. `None` opts out, which is the one way
    /// to let a read pull an unbounded result set into memory: explicit and
    /// visible, like every other degradation in this crate.
    pub(crate) max_rows: Option<NonZeroU32>,
    /// The most rows one [`ActionInput::Batch`](crate::ActionInput::Batch) may
    /// carry — default [`DEFAULT_MAX_BATCH`]. A larger batch is rejected with
    /// [`Error::Invalid`](crate::Error::Invalid) before any row is staged.
    pub(crate) max_batch: NonZeroU32,
    /// How deep a nested relationship load may go — default
    /// [`DEFAULT_MAX_LOAD_DEPTH`].
    ///
    /// Depth is counted in relationship hops: `"comments"` is 1,
    /// `"comments.author"` is 2. A request that asks for more is rejected with
    /// [`Error::Invalid`](crate::Error::Invalid) **before any read runs**, rather
    /// than served partially — a truncated object graph is a silently wrong
    /// answer, which this crate refuses everywhere else too.
    pub(crate) max_load_depth: NonZeroU32,
    /// An optional per-action metrics sink (default: `None` — no observation).
    /// The domain calls [`Metrics::record`](crate::metrics::Metrics::record) once
    /// per action with a [`MetricSample`](crate::metrics::MetricSample); the
    /// backend is entirely the consumer's. See [`crate::metrics`].
    pub(crate) metrics: Option<Arc<dyn crate::metrics::Metrics>>,
}

impl Default for DomainConfig {
    fn default() -> Self {
        Self {
            resources: Vec::new(),
            extensions: Vec::new(),
            event_handlers: Vec::new(),
            event_stagers: Vec::new(),
            policies: PolicySet::new(),
            clock: Arc::new(SystemClock),
            id_generator: Arc::new(DefaultIdGenerator::default()),
            max_rows: Some(DEFAULT_MAX_ROWS),
            max_batch: DEFAULT_MAX_BATCH,
            max_load_depth: DEFAULT_MAX_LOAD_DEPTH,
            metrics: None,
        }
    }
}

/// The builder for a [`Domain`] — the one way to construct one.
///
/// Reach it with [`Domain::builder`]. Every setter takes and returns `self`, so
/// calls chain; [`build`](DomainBuilder::build) validates and constructs.
/// Everything not set keeps its default — an empty, **default-deny** policy set
/// included, so a domain you never call
/// [`permissive`](DomainBuilder::permissive) on stays fail-closed.
#[derive(Default)]
pub struct DomainBuilder {
    config: DomainConfig,
    domain_context: DomainContext,
}

impl DomainBuilder {
    /// A fresh builder with every setting at its default.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a resource by type. Call once per resource; order is
    /// irrelevant.
    pub fn register<R: Resource>(mut self) -> Self {
        self.config.resources.push(crate::resource::erase::<R>());
        self
    }

    /// Replace the authorization policies. Without this the builder keeps the
    /// **default-deny** empty set — see [`permissive`](DomainBuilder::permissive)
    /// to run open deliberately.
    pub fn policies(mut self, policies: PolicySet) -> Self {
        self.config.policies = policies;
        self
    }

    /// Run the domain **open**: install [`PolicySet::permissive`], admitting every
    /// operation. This is an explicit opt-out of the fail-closed default, for a
    /// trusted service or a demo where authorization is out of scope — never the
    /// silent default.
    pub fn permissive(mut self) -> Self {
        self.config.policies = PolicySet::permissive();
        self
    }

    /// Add an [`Extension`] applied to every action. Repeatable; extensions run in
    /// registration order.
    pub fn extension(mut self, extension: Arc<dyn Extension>) -> Self {
        self.config.extensions.push(extension);
        self
    }

    /// Add an [`EventHandler`] handed the [`DomainEvent`](crate::DomainEvent) after every committed
    /// action. Repeatable.
    pub fn event_handler(mut self, handler: Arc<dyn EventHandler>) -> Self {
        self.config.event_handlers.push(handler);
        self
    }

    /// Add an [`EventStager`](crate::EventStager): it records each committed
    /// action's event inside the write transaction (the transactional outbox).
    /// Repeatable. With one registered, writes require a transactional
    /// [`Store`](crate::Store).
    pub fn event_stager(mut self, stager: Arc<dyn crate::event::EventStager>) -> Self {
        self.config.event_stagers.push(stager);
        self
    }

    /// Set the [`Clock`] used to stamp timestamps (default: [`SystemClock`]).
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.config.clock = clock;
        self
    }

    /// Set how a primary key is generated when a `create` omits one (default:
    /// [`DefaultIdGenerator`], random UUID v4 strings). Pass a function
    /// `fn(resource: &str, pk: &str) -> impl Into<Value>`, or any
    /// [`IdGenerator`]; see [`crate::id`] for an example.
    pub fn id_generator(mut self, id_generator: impl IdGenerator + 'static) -> Self {
        self.config.id_generator = Arc::new(id_generator);
        self
    }

    /// Set the row ceiling applied to a read that carries no
    /// [`Query::limit`](crate::Query::limit) of its own — default
    /// [`DEFAULT_MAX_ROWS`].
    ///
    /// A read is bounded whether or not the caller thought about it: a result
    /// set that exceeds the ceiling is **refused** with
    /// [`Error::Unsupported`](crate::Error::Unsupported), never silently
    /// truncated. See [`unbounded_rows`](DomainBuilder::unbounded_rows) to opt
    /// out.
    #[must_use]
    pub fn max_rows(mut self, max_rows: NonZeroU32) -> Self {
        self.config.max_rows = Some(max_rows);
        self
    }

    /// Let a read pull an **unbounded** result set — remove the row ceiling
    /// entirely.
    ///
    /// The opt-out exists because some reads legitimately walk a whole table (an
    /// export, a reindex). It is deliberately a named method rather than a bare
    /// `None`: an unbounded read should be something a deployment *chose*, not
    /// something it defaulted into.
    #[must_use]
    pub fn unbounded_rows(mut self) -> Self {
        self.config.max_rows = None;
        self
    }

    /// Set the most rows one batch create may carry — default
    /// [`DEFAULT_MAX_BATCH`]. A larger batch is rejected with
    /// [`Error::Invalid`](crate::Error::Invalid) before any row is staged.
    #[must_use]
    pub fn max_batch(mut self, max_batch: NonZeroU32) -> Self {
        self.config.max_batch = max_batch;
        self
    }

    /// Set how deep a nested relationship load may go — default
    /// [`DEFAULT_MAX_LOAD_DEPTH`]. Depth counts relationship hops
    /// (`"comments.author"` is 2); a deeper request is rejected with
    /// [`Error::Invalid`](crate::Error::Invalid) before any read runs.
    pub fn max_load_depth(mut self, max_load_depth: NonZeroU32) -> Self {
        self.config.max_load_depth = max_load_depth;
        self
    }

    /// Set the per-action [`Metrics`](crate::metrics::Metrics) sink (default:
    /// none).
    pub fn metrics(mut self, metrics: Arc<dyn crate::metrics::Metrics>) -> Self {
        self.config.metrics = Some(metrics);
        self
    }

    /// Register a shared client into the [`DomainContext`] — reachable later with
    /// [`HandlerContext::client`](crate::HandlerContext::client). Repeatable.
    pub fn client<T: Send + Sync + 'static>(mut self, client: T) -> Self {
        self.domain_context.insert(client);
        self
    }

    /// Register a shared client that also needs an orderly shutdown: reachable
    /// like [`client`](DomainBuilder::client), and closed by
    /// [`Domain::close`](crate::Domain::close) in reverse registration order.
    pub fn closable_client<T: crate::lifecycle::Closable + Clone>(mut self, client: T) -> Self {
        self.domain_context.insert_closable(client);
        self
    }

    /// Validate and build the [`Domain`], **panicking** on an inconsistent
    /// configuration (a relationship to an unregistered resource, a duplicate
    /// resource, …). Use [`try_build`](DomainBuilder::try_build) to handle the
    /// error instead.
    pub fn build(self) -> Domain {
        Domain::new(self.config, self.domain_context)
    }

    /// Validate and build the [`Domain`], returning
    /// [`Error::Invalid`](crate::Error::Invalid) on an inconsistent configuration.
    ///
    /// The registry is validated **at construction**, so a mistake surfaces at
    /// startup instead of as a runtime failure on some future request. Checked:
    ///
    /// - resource names are unique; attribute and action names are unique per
    ///   resource; a generic action carries a handler;
    /// - every relationship points at a registered destination resource, its
    ///   `source_attribute` exists on the declaring resource and its
    ///   `destination_attribute` on the destination; a `through` join resource is
    ///   registered and carries both join attributes;
    /// - every aggregate rolls up a declared relationship, and aggregate /
    ///   computed names collide with neither each other nor the attributes;
    /// - a [`TenantStrategy::Attribute`](crate::TenantStrategy::Attribute)
    ///   discriminator exists as an attribute;
    /// - every policy scope refers to a registered resource, and an
    ///   action/attribute scope to a declared action/attribute.
    pub fn try_build(self) -> Result<Domain> {
        Domain::try_new(self.config, self.domain_context)
    }
}
