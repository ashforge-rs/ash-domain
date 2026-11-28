//! Persistence: the [`DataLayer`] seam.
//!
//! A resource is backed by a `DataLayer`, which knows how to create, read,
//! update, and destroy [`Record`]s. It is the primary extension point: the core
//! ships one implementation — the in-memory layer ([`memory`]) — and everything
//! else (a file, a database, a socket to a remote store) is the consumer's to
//! `impl DataLayer for`.
//!
//! Records are addressed by their primary-key value; the domain passes the
//! primary-key attribute name so a layer need not guess it.
//!
//! A read is issued as a [`Query`], and every part of it except
//! [`params`](crate::Query::params) is a contract the layer **must** honour:
//!
//! - [`Query::filter`](crate::Query::filter) — return only matching rows, with
//!   the semantics documented on [`Filter`](crate::Filter). The domain puts the
//!   tenant predicate here, so ignoring it leaks rows across tenants. Every
//!   attribute it names is declared on the resource, so a layer may use them as
//!   column names; a layer over a store with no query language can apply it
//!   with [`Filter::matches`](crate::Filter::matches).
//! - [`Query::limit`](crate::Query::limit) — return at most that many rows. The
//!   domain checks the count and fails the read ([`Error::DataLayer`]) if the
//!   layer overran it, rather than truncating and hiding the breach.
//! - [`Query::sort`](crate::Query::sort) with [`Query::after`](crate::Query::after)
//!   (keyset) or [`Query::offset`](crate::Query::offset) — order the rows and
//!   start at the requested position.
//!
//! A layer that cannot execute some part of a query returns
//! [`Error::Unsupported`] rather than degrading silently. Run [`conformance`]
//! against your layer to check all of this.
//!
//! The trait is deliberately minimal — just CRUD. Anything beyond it
//! (transactions, batching, savepoints, streaming) is **the consumer's to add**:
//! define your own trait that extends `DataLayer` with the methods you need,
//! implement it for your storage, and drive it through a backend of your own (a
//! [`Store`](crate::Store)). The core neither provides nor assumes a transaction
//! lifecycle.

use std::collections::HashMap;

use async_trait::async_trait;

use crate::aggregate::Aggregate;
use crate::error::{Error, Result};
use crate::query::Query;
use crate::value::{Record, Value};

pub mod conformance;
pub mod memory;

/// Pluggable storage for a domain's records: create, read, update, destroy.
///
/// This is the agnostic base every backend implements. It is intentionally just
/// CRUD; a consumer that needs more (transactions, batching, …) extends it with
/// their own trait and implementation.
///
/// Beyond CRUD, the trait exposes **optional push-down hooks** with defaults
/// that decline — [`aggregate`](DataLayer::aggregate) is the first. A layer that
/// can compute something in storage (a SQL `COUNT`) overrides the hook; a layer
/// that can't leaves the default, and the [`Domain`](crate::Domain) falls back to
/// its own reference computation. No layer is *required* to implement them, so
/// the seam adds capability without adding obligation.
#[async_trait]
pub trait DataLayer: Send + Sync {
    /// Insert a new record for `resource`. `pk` is the primary-key attribute
    /// name; the record is expected to carry a value for it.
    async fn create(&self, resource: &str, pk: &str, record: Record) -> Result<Record>;

    /// Read the records of `query.resource` matching the query.
    ///
    /// Apply, in order: the [`filter`](Query::filter), the [`sort`](Query::sort)
    /// and [`after`](Query::after) cursor, the [`offset`](Query::offset), then
    /// the [`limit`](Query::limit). Read [`Query::tenant`] if this layer
    /// partitions by tenant. Ignore [`Query::params`] — it is input for the
    /// action's preparations, not for the layer. Return
    /// [`Error::Unsupported`] for anything the layer cannot execute.
    async fn read(&self, query: &Query) -> Result<Vec<Record>>;

    /// Persist several records of `resource` in one call, returning them in the
    /// order they were given.
    ///
    /// The default implementation creates them one at a time, so **every layer
    /// already satisfies this** — override it only when your storage can do
    /// better (a multi-row `INSERT`, a batch API call). Overriding changes
    /// throughput, never semantics: the domain has already staged, authorized,
    /// and validated every row before calling this, and expects one returned
    /// record per input row, in order.
    ///
    /// It is **not** an atomicity boundary. A layer whose batch insert is atomic
    /// may make it so, but the domain does not assume it: when the store offers
    /// [`Store::begin`](crate::Store::begin) the batch already runs inside that
    /// transaction, which is where atomicity comes from. A default-implementation
    /// layer that fails halfway leaves the earlier rows written unless a
    /// transaction rolls them back — the same contract as any other write here.
    async fn create_many(
        &self,
        resource: &str,
        pk: &str,
        records: Vec<Record>,
    ) -> Result<Vec<Record>> {
        let mut created = Vec::with_capacity(records.len());
        for record in records {
            created.push(self.create(resource, pk, record).await?);
        }
        Ok(created)
    }

    /// Fetch a single record by primary-key value.
    async fn get(&self, resource: &str, pk: &str, id: &Value) -> Result<Option<Record>>;

    /// Merge `changes` into the record identified by `id` and return the result.
    async fn update(
        &self,
        resource: &str,
        pk: &str,
        id: &Value,
        changes: &Record,
    ) -> Result<Record>;

    /// Apply `changes` to the record identified by `id` **only if** its current
    /// version attribute still equals `expected` — the conditional write behind
    /// optimistic concurrency.
    ///
    /// `version_attribute` names the column holding the row version, and
    /// `changes` already carries its **new** value (the domain bumps it before
    /// calling). The layer must perform the compare and the write as **one
    /// atomic step** — a `UPDATE … WHERE id = ? AND version = ?`, a conditional
    /// put, a compare-and-swap. Reading the version and then writing in two
    /// steps reintroduces the very race this exists to close.
    ///
    /// Return [`Error::Conflict`] when the row exists but
    /// its version does not match, and
    /// [`Error::NotFound`] when there is no such row.
    ///
    /// The default implementation **declines** with
    /// [`Error::Unsupported`], so a layer that cannot
    /// do a conditional write says so loudly instead of silently degrading to a
    /// last-writer-wins update. The domain only calls this for a resource that
    /// declares a [`version_attribute`](crate::Resource::version_attribute), so
    /// a layer that never serves such a resource need not implement it.
    async fn update_versioned(
        &self,
        resource: &str,
        pk: &str,
        id: &Value,
        changes: &Record,
        version_attribute: &str,
        expected: &Value,
    ) -> Result<Record> {
        let _ = (pk, id, changes, version_attribute, expected);
        Err(Error::Unsupported(format!(
            "this data layer does not implement update_versioned, but `{resource}` declares a \
             version attribute: implement the conditional write, or drop \
             Resource::version_attribute for that resource"
        )))
    }

    /// Remove the record identified by `id`. Idempotent.
    async fn destroy(&self, resource: &str, pk: &str, id: &Value) -> Result<()>;

    /// **Optional push-down:** compute `aggregate` over the rows matching
    /// `query`, grouped by `group_by`, entirely in storage.
    ///
    /// `query` is a read of the related resource whose filter is
    /// `group_by IN (parent keys)` plus the tenant predicate, exactly as a load
    /// of those rows would be — apply all of it. This is the hook a SQL layer
    /// overrides to turn "count each author's posts" into one
    /// `SELECT author_id, COUNT(*) … WHERE <filter> GROUP BY author_id` instead
    /// of loading every related row. Return `Ok(Some(map))` keyed by
    /// [`value_key`](crate::value::value_key) of each `group_by` value, with the
    /// rolled-up [`Value`] for each; return `Ok(None)` (the default) to decline,
    /// in which case the [`Domain`](crate::Domain) loads the related rows and
    /// applies [`Aggregate::compute`] itself.
    ///
    /// A key absent from the returned map is treated as the aggregate's empty
    /// value (e.g. a count of `0`).
    async fn aggregate(
        &self,
        query: &Query,
        group_by: &str,
        aggregate: &Aggregate,
    ) -> Result<Option<HashMap<String, Value>>> {
        let _ = (query, group_by, aggregate);
        Ok(None)
    }
}

/// An open **unit of work** over a [`DataLayer`] — the optional atomicity seam.
///
/// A `Transaction` *is* a [`DataLayer`]: inside the boundary the
/// [`Domain`](crate::Domain) issues the **same** create/read/update/destroy calls
/// it makes against a bare layer, only they are staged and become durable together
/// on [`commit`](Transaction::commit). Dropping the handle without committing —
/// or calling [`rollback`](Transaction::rollback) — discards them.
///
/// The core opens one only when a [`Store`](crate::Store) offers it via
/// [`Store::begin`](crate::Store::begin); a store that declines keeps the
/// non-transactional path (persist commits immediately, best-effort events). The
/// core ships **no** transaction runtime — a real implementation wraps whatever
/// its storage provides (a SQL `BEGIN`/`COMMIT`, a batch buffer). See
/// `docs/transaction-seam.md`.
///
/// `commit`/`rollback` take `self: Box<Self>` so a spent transaction cannot be
/// reused — the type system enforces it, the same way [`HandlerContext::complete`]
/// consumes a handler context.
///
/// [`HandlerContext::complete`]: crate::HandlerContext::complete
#[async_trait]
pub trait Transaction: DataLayer {
    /// Make every operation issued through this handle durable, then close it.
    /// Consumes the transaction. An `Err` means the commit itself failed and the
    /// unit of work did **not** take effect.
    async fn commit(self: Box<Self>) -> Result<()>;

    /// Discard every operation issued through this handle and close it. Consumes
    /// the transaction. The core calls this when a step *after* persist (e.g. an
    /// `after_action` extension) fails, so the write is undone rather than left
    /// committed.
    async fn rollback(self: Box<Self>) -> Result<()>;
}
