//! Backend-agnostic reads: a [`Query`] names a resource, a [`Filter`] that
//! selects its rows, and the order, bound and page to return them in.
//!
//! Every part of a query except [`params`](Query::params) has a meaning the
//! core defines and every [`DataLayer`](crate::datalayer::DataLayer) must
//! honour, so a read returns the same rows whichever layer runs it:
//!
//! - [`filter`](Query::filter) — which rows match. See [`Filter`]. The domain
//!   folds tenant scoping into it, so a layer that ignores it leaks rows across
//!   tenants.
//! - [`limit`](Query::limit) — the **row bound**: a hard ceiling on how many rows
//!   the layer may return. The domain sets it itself, from
//!   [`DomainBuilder::max_rows`](crate::DomainBuilder::max_rows), when a caller
//!   leaves it unset — so a read is bounded whether or not the caller thought
//!   about it — and checks it on the way back.
//! - [`sort`](Query::sort) with [`after`](Query::after) or
//!   [`offset`](Query::offset) — the **ordering and paging** contract. A page
//!   needs an order, so a bound without a sort is an arbitrary subset; on top of
//!   an order a caller resumes either by keyset cursor (forward-only, stable
//!   under concurrent writes) or by offset (random access to page *n*, at the
//!   cost of a boundary that moves). Never both — the domain refuses a query
//!   carrying two positions.
//! - [`tenant`](Query::tenant) / [`across_tenants`](Query::across_tenants) —
//!   for a layer that partitions storage by tenant.
//! - [`load`](Query::load) / [`aggregates`](Query::aggregate_names) /
//!   [`computed`](Query::computed) — relationship loads and derived values the
//!   *domain* resolves after the layer returns.
//!
//! [`params`](Query::params) is the one free-form part: inputs for the read
//! action's own [`Preparation`](crate::action::Preparation)s, which typically
//! turn them into filter predicates. Data layers do not interpret it.

use crate::error::Result;
use crate::filter::Filter;
use crate::value::{IntoRecord, Record, Value};

/// A declarative read over a resource.
///
/// Build one with [`Query::new`] and refine it with the builder methods:
///
/// ```
/// use ash_domain::{Filter, Query};
///
/// let q = Query::new("note")
///     .filter(Filter::eq("done", false))
///     .sort_desc("created_at")
///     .limit(10);
/// # let _ = q;
/// ```
#[derive(Clone, Debug, Default)]
pub struct Query {
    /// The resource being read.
    pub resource: String,
    /// Which rows to return, or `None` for every row. Data layers must apply it;
    /// see [`Filter`].
    pub filter: Option<Filter>,
    /// Free-form inputs for the read action's
    /// [`Preparation`](crate::action::Preparation)s — a search term, a flag — which
    /// typically turn them into [`filter`](Query::filter) predicates. The core and
    /// the data layers attach no meaning to it.
    pub params: Record,
    /// Relationships to load alongside each record. Resolved by the
    /// [`Domain`](crate::Domain) against the abstract data layer after the read.
    pub load: Vec<String>,
    /// The tenant this read is scoped to, if any. The domain sets it from the
    /// [`Context`](crate::Context) for a tenant-scoped resource. Under the
    /// [`Attribute`](crate::TenantStrategy::Attribute) strategy the domain also
    /// adds the matching predicate to [`filter`](Query::filter); a
    /// [`Layer`](crate::TenantStrategy::Layer)-strategy layer reads this field
    /// to pick the partition.
    pub tenant: Option<Value>,
    /// A hard upper bound on the number of rows the layer may return, or `None`
    /// for "the caller set no bound" — in which case the domain sets one from
    /// [`DomainBuilder::max_rows`](crate::DomainBuilder::max_rows) before the layer
    /// ever sees the query.
    ///
    /// A layer must return at most this many rows
    /// (a SQL `LIMIT`, a scan cut short, a page size on an API call); the domain
    /// verifies the count on the way back and fails the read with
    /// [`Error::DataLayer`](crate::Error::DataLayer) if the layer overran it,
    /// rather than truncating and hiding the breach.
    ///
    /// `Some(0)` is a legitimate request for an empty result, not "unbounded" —
    /// that is why this is a plain `u32` and not a `NonZeroU32`.
    pub limit: Option<u32>,
    /// Whether this is a sanctioned **cross-tenant** read — the domain dropped the
    /// tenant predicate because the caller opted in via
    /// [`Context::allow_cross_tenant`](crate::Context::allow_cross_tenant). A
    /// partitioning ([`Layer`](crate::TenantStrategy::Layer)) data layer must read
    /// across partitions when this is set; audit can see the read for what it is.
    /// Never set on a global (non-tenant) resource — there is nothing to cross.
    pub across_tenants: bool,
    /// Names of declared [`Aggregate`](crate::aggregate::Aggregate)s to compute
    /// alongside each row. Resolved by the domain; an unknown name is an error.
    pub aggregate_names: Vec<String>,
    /// Names of declared [`Computed`](crate::aggregate::Computed) fields to
    /// compute for each row. Resolved by the domain; an unknown name is an error.
    pub computed: Vec<String>,
    /// The **sort order**, outermost key first, or empty for "the layer's
    /// natural order".
    ///
    /// Like [`limit`](Query::limit) this is a contract point, not an ordinary
    /// param: a layer that cannot sort by these keys must say so
    /// ([`Error::Unsupported`](crate::Error::Unsupported)) rather than return
    /// rows in some other order, because a bounded read of unordered rows is an
    /// arbitrary subset rather than a page. The domain validates every key names
    /// a declared attribute before the layer sees it.
    ///
    /// **Nulls** come first in ascending order and last in descending order
    /// (SQLite's default; a PostgreSQL layer needs `NULLS FIRST` / `NULLS
    /// LAST`). A [`after`](Query::after) cursor may hold a null, and resuming
    /// must follow the same rule.
    ///
    /// The domain adds the primary key as the last key of every sorted read, so
    /// the order the layer receives has no ties.
    pub sort: Vec<SortKey>,
    /// Resume a previous page: return only rows that fall **after** this cursor
    /// in the query's [`sort`](Query::sort) order.
    ///
    /// Produced by [`Page::cursor`](crate::Page::cursor) from a previous read and passed back
    /// verbatim. The layer decodes it with [`Cursor::keys`] and turns it into a
    /// keyset predicate. Meaningless without a `sort`, which is why the domain
    /// rejects the combination.
    pub after: Option<Cursor>,
    /// Skip this many rows of the sorted result set before returning any — the
    /// **offset** of offset/limit pagination.
    ///
    /// Like [`limit`](Query::limit) and [`sort`](Query::sort) this is a contract
    /// point, not an ordinary param: a layer must skip exactly this many rows of
    /// the order it was asked for (a SQL `OFFSET`, a scan advanced before
    /// collecting), or decline with
    /// [`Error::Unsupported`](crate::Error::Unsupported).
    ///
    /// Offset paging is the weaker of the two models the core offers, and
    /// deliberately so: rows inserted or removed before the offset between two
    /// pages shift every later row, so a caller walking pages can see a row
    /// twice or miss it entirely. It is here because it buys what a cursor
    /// cannot — random access to page *n* — which is what a numbered pager
    /// needs. Prefer [`after`](Query::after) whenever the caller only ever walks
    /// forward. The two are mutually exclusive: a query carrying both describes
    /// two different positions, and the domain rejects it.
    ///
    /// Meaningless without a `sort` for the same reason [`limit`](Query::limit)
    /// is — skipping rows of an arbitrary order yields an arbitrary subset — so
    /// the domain rejects that combination too.
    pub offset: Option<u32>,
}

/// The direction of one [`SortKey`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SortDirection {
    /// Smallest first.
    Ascending,
    /// Largest first.
    Descending,
}

/// One key of a [`Query`]'s sort order: an attribute name and a direction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortKey {
    /// The attribute to sort by. The domain checks it is declared on the
    /// resource before the layer sees the query.
    pub attribute: String,
    /// Which way to sort it.
    pub direction: SortDirection,
}

impl SortKey {
    /// Sort by `attribute`, smallest first.
    pub fn asc(attribute: impl Into<String>) -> Self {
        Self {
            attribute: attribute.into(),
            direction: SortDirection::Ascending,
        }
    }

    /// Sort by `attribute`, largest first.
    pub fn desc(attribute: impl Into<String>) -> Self {
        Self {
            attribute: attribute.into(),
            direction: SortDirection::Descending,
        }
    }
}

/// An opaque position in a sorted result set — the "resume here" token of
/// keyset pagination.
///
/// A cursor carries the **sort-key values of the last row of a page**, nothing
/// else: no offset, no snapshot, no server state. A layer resumes by asking for
/// rows ordered after those values, which is why paging this way neither skips
/// nor repeats rows when the underlying data changes between pages — the defect
/// an `OFFSET` has and this does not.
///
/// It is deliberately **opaque to callers**: build one only with
/// [`Page::cursor`](crate::Page::cursor), and read it only from inside a data layer with
/// [`keys`](Cursor::keys). Callers pass it back verbatim.
#[derive(Clone, Debug, PartialEq)]
pub struct Cursor {
    /// The last row's value for each key of the query's sort order, in the same
    /// order as [`Query::sort`].
    keys: Vec<Value>,
}

impl Cursor {
    /// The sort-key values this cursor points at, in [`Query::sort`] order —
    /// what a [`DataLayer`](crate::datalayer::DataLayer) needs to build its
    /// keyset predicate.
    pub fn keys(&self) -> &[Value] {
        &self.keys
    }

    /// Build a cursor from raw sort-key values. For a data layer that
    /// round-trips a cursor through its own encoding; ordinary callers use
    /// [`Page::cursor`](crate::Page::cursor).
    pub fn from_keys(keys: Vec<Value>) -> Self {
        Self { keys }
    }
}

impl Query {
    /// Start an unfiltered query against `resource`.
    pub fn new(resource: impl Into<String>) -> Self {
        Self {
            resource: resource.into(),
            ..Default::default()
        }
    }

    /// Narrow the read with `filter`, combined with **and** with any filter
    /// already set.
    #[must_use]
    pub fn filter(mut self, filter: Filter) -> Self {
        self.add_filter(filter);
        self
    }

    /// In-place form of [`filter`](Query::filter), for a
    /// [`Preparation`](crate::action::Preparation) narrowing the query it is
    /// handed.
    pub fn add_filter(&mut self, filter: Filter) {
        self.filter = Some(match self.filter.take() {
            Some(existing) => existing.and(filter),
            None => filter,
        });
    }

    /// Set a preparation input in [`params`](Query::params).
    #[must_use]
    pub fn param(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.params.insert(key, value);
        self
    }

    /// Merge a typed struct (anything [`IntoRecord`]) into
    /// [`params`](Query::params). Fallible because [`IntoRecord`] is.
    pub fn params(mut self, params: impl IntoRecord) -> Result<Self> {
        self.params.0.extend(params.into_record()?.0);
        Ok(self)
    }

    /// Bound the read to at most `limit` rows.
    ///
    /// The layer must honour it (see [`Query::limit`]); the domain checks that it
    /// did. A caller-set bound is taken as deliberate and passed through
    /// untouched — the domain's own
    /// [`max_rows`](crate::DomainBuilder::max_rows) ceiling only fills in for a
    /// read that carries no bound of its own.
    ///
    /// ```
    /// use ash_domain::Query;
    /// let q = Query::new("note").limit(50);
    /// assert_eq!(q.limit, Some(50));
    /// ```
    #[must_use]
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Sort the read by `attribute`, ascending — appending to any sort keys
    /// already set, so repeated calls build a compound order.
    ///
    /// ```
    /// use ash_domain::Query;
    /// let q = Query::new("note").sort_asc("created_at").sort_desc("id");
    /// assert_eq!(q.sort.len(), 2);
    /// ```
    #[must_use]
    pub fn sort_asc(mut self, attribute: impl Into<String>) -> Self {
        self.sort.push(SortKey::asc(attribute));
        self
    }

    /// Sort the read by `attribute`, descending. See
    /// [`sort_asc`](Query::sort_asc).
    #[must_use]
    pub fn sort_desc(mut self, attribute: impl Into<String>) -> Self {
        self.sort.push(SortKey::desc(attribute));
        self
    }

    /// Resume after `cursor` — the next page of the read that produced it.
    ///
    /// The sort order must match the one the cursor came from; the domain
    /// refuses a cursor on an unsorted read, since there is no order to resume.
    #[must_use]
    pub fn after(mut self, cursor: Cursor) -> Self {
        self.after = Some(cursor);
        self
    }

    /// Skip the first `offset` rows of the sorted result set.
    ///
    /// The offset-paging counterpart of [`after`](Query::after), and mutually
    /// exclusive with it: page `n` of a numbered pager is
    /// `.offset(n * page_size).limit(page_size)`. Requires a
    /// [`sort`](Query::sort) — the domain rejects an offset without one, since
    /// skipping rows of an unordered read skips arbitrary rows. See
    /// [`Query::offset`] for why a cursor is the better default.
    ///
    /// ```
    /// use ash_domain::Query;
    /// let q = Query::new("note").sort_asc("id").offset(50).limit(25);
    /// assert_eq!(q.offset, Some(50));
    /// ```
    #[must_use]
    pub fn offset(mut self, offset: u32) -> Self {
        self.offset = Some(offset);
        self
    }

    /// Request `relationships` be loaded alongside each row.
    pub fn load<I, S>(mut self, relationships: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.load.extend(relationships.into_iter().map(Into::into));
        self
    }

    /// Request declared aggregates be computed for each row.
    pub fn aggregates<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.aggregate_names
            .extend(names.into_iter().map(Into::into));
        self
    }

    /// Request declared computed fields be computed for each row.
    pub fn computed<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.computed.extend(names.into_iter().map(Into::into));
        self
    }

    /// Rows of `resource` whose `attr` is one of `keys` — the read behind
    /// fetching by primary key and loading a relationship.
    pub fn key_set(resource: impl Into<String>, attr: impl Into<String>, keys: Vec<Value>) -> Self {
        Query::new(resource).filter(Filter::is_in(attr, keys))
    }
}

/// A [`Filter`] on its own is a query with no resource name: the executor
/// stamps the resource of the action it runs against.
///
/// ```
/// use ash_domain::{ActionInput, Filter};
///
/// let input = ActionInput::read(Filter::eq("owner", "alice"));
/// # let _ = input;
/// ```
impl From<Filter> for Query {
    fn from(filter: Filter) -> Self {
        Query {
            filter: Some(filter),
            ..Query::default()
        }
    }
}
