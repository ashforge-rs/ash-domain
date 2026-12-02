//! [`Filter`] — which rows a read returns, in a form every data layer shares.
//!
//! A filter is a small tree of predicates over a resource's attributes:
//! comparisons, set membership, null checks, and `and` / `or` / `not`. The
//! domain owns its meaning, so the same filter selects the same rows on the
//! in-memory layer in tests and on a SQL layer in production.
//!
//! ```
//! use ash_domain::Filter;
//!
//! let open_and_urgent = Filter::eq("done", false).and(Filter::gte("priority", 3));
//! let mine_or_unassigned = Filter::eq("owner", "alice").or(Filter::is_null("owner"));
//! let filter = open_and_urgent.and(mine_or_unassigned);
//! # let _ = filter;
//! ```
//!
//! # Semantics
//!
//! Filters follow SQL's rules, so a SQL layer can translate them directly:
//!
//! - A comparison against a missing or `Null` attribute, or against a `Null`
//!   value, is *unknown* — neither true nor false. Use [`Filter::is_null`] to
//!   match nulls.
//! - Comparing values of different types (a string to an integer) is unknown.
//! - `and`, `or` and `not` use three-valued logic: `not(unknown)` is unknown,
//!   `false and unknown` is false, `true or unknown` is true.
//! - A row is returned only when the filter is **true** for it.
//!
//! [`Filter::matches`] implements exactly these rules, for layers that filter
//! in process.
//!
//! # For data-layer authors
//!
//! A layer receives the filter as [`Query::filter`](crate::Query::filter) and
//! must apply it — returning extra rows is a correctness bug, and for a
//! tenant-scoped resource a data leak, because the domain folds the tenant
//! predicate into the filter. A layer that cannot express part of a filter
//! returns [`Error::Unsupported`](crate::Error::Unsupported) rather than
//! ignoring it.
//!
//! The domain checks every attribute named in a filter is declared on the
//! resource before the layer sees it, and resolves every
//! [`Related`](Filter::Related) node into an [`In`](Filter::In) first, so a
//! layer never has to handle `Related`.

use std::cmp::Ordering;

use crate::value::{Record, Value};

/// A predicate over a resource's attributes. See the [module docs](self).
#[derive(Clone, Debug, PartialEq)]
pub enum Filter {
    /// `attribute <op> value`.
    Compare {
        /// The attribute compared.
        attribute: String,
        /// The comparison.
        op: CompareOp,
        /// The value compared against.
        value: Value,
    },
    /// `attribute` equals one of `values`. An empty list matches nothing.
    In {
        /// The attribute tested.
        attribute: String,
        /// The admitted values.
        values: Vec<Value>,
    },
    /// `attribute` is missing or `Null`.
    IsNull {
        /// The attribute tested.
        attribute: String,
    },
    /// Every filter is true. An empty `And` is true.
    And(Vec<Filter>),
    /// At least one filter is true. An empty `Or` is false.
    Or(Vec<Filter>),
    /// The filter is false.
    Not(Box<Filter>),
    /// Rows related through `relationship` to at least one row matching
    /// `filter`. The domain resolves this into an [`In`](Filter::In) before the
    /// data layer runs, so layers never receive it.
    Related {
        /// A relationship declared on the resource being read.
        relationship: String,
        /// The filter over the related resource.
        filter: Box<Filter>,
    },
}

/// The comparison in a [`Filter::Compare`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompareOp {
    /// Equal.
    Eq,
    /// Not equal.
    Ne,
    /// Less than.
    Lt,
    /// Less than or equal.
    Lte,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    Gte,
}

impl CompareOp {
    /// The SQL spelling of the operator: `=`, `<>`, `<`, `<=`, `>`, `>=`.
    pub fn as_sql(self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Ne => "<>",
            Self::Lt => "<",
            Self::Lte => "<=",
            Self::Gt => ">",
            Self::Gte => ">=",
        }
    }

    fn holds(self, ord: Ordering) -> bool {
        match self {
            Self::Eq => ord == Ordering::Equal,
            Self::Ne => ord != Ordering::Equal,
            Self::Lt => ord == Ordering::Less,
            Self::Lte => ord != Ordering::Greater,
            Self::Gt => ord == Ordering::Greater,
            Self::Gte => ord != Ordering::Less,
        }
    }
}

impl Filter {
    fn compare(attribute: impl Into<String>, op: CompareOp, value: impl Into<Value>) -> Self {
        Self::Compare {
            attribute: attribute.into(),
            op,
            value: value.into(),
        }
    }

    /// `attribute = value`.
    pub fn eq(attribute: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::compare(attribute, CompareOp::Eq, value)
    }

    /// `attribute <> value`.
    pub fn ne(attribute: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::compare(attribute, CompareOp::Ne, value)
    }

    /// `attribute < value`.
    pub fn lt(attribute: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::compare(attribute, CompareOp::Lt, value)
    }

    /// `attribute <= value`.
    pub fn lte(attribute: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::compare(attribute, CompareOp::Lte, value)
    }

    /// `attribute > value`.
    pub fn gt(attribute: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::compare(attribute, CompareOp::Gt, value)
    }

    /// `attribute >= value`.
    pub fn gte(attribute: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::compare(attribute, CompareOp::Gte, value)
    }

    /// `attribute` is one of `values`.
    pub fn is_in<V: Into<Value>>(
        attribute: impl Into<String>,
        values: impl IntoIterator<Item = V>,
    ) -> Self {
        Self::In {
            attribute: attribute.into(),
            values: values.into_iter().map(Into::into).collect(),
        }
    }

    /// `attribute` is missing or `Null`.
    pub fn is_null(attribute: impl Into<String>) -> Self {
        Self::IsNull {
            attribute: attribute.into(),
        }
    }

    /// Rows related through `relationship` to a row matching `filter`.
    ///
    /// ```
    /// use ash_domain::Filter;
    ///
    /// // Authors who wrote at least one post tagged "rust".
    /// let f = Filter::related("posts", Filter::eq("tag", "rust"));
    /// # let _ = f;
    /// ```
    pub fn related(relationship: impl Into<String>, filter: Filter) -> Self {
        Self::Related {
            relationship: relationship.into(),
            filter: Box::new(filter),
        }
    }

    /// Both `self` and `other` hold. Nested `And`s are flattened.
    #[must_use]
    pub fn and(self, other: Filter) -> Self {
        match (self, other) {
            (Self::And(mut a), Self::And(b)) => {
                a.extend(b);
                Self::And(a)
            }
            (Self::And(mut a), f) => {
                a.push(f);
                Self::And(a)
            }
            (f, Self::And(mut b)) => {
                b.insert(0, f);
                Self::And(b)
            }
            (a, b) => Self::And(vec![a, b]),
        }
    }

    /// `self` or `other` holds. Nested `Or`s are flattened.
    #[must_use]
    pub fn or(self, other: Filter) -> Self {
        match (self, other) {
            (Self::Or(mut a), Self::Or(b)) => {
                a.extend(b);
                Self::Or(a)
            }
            (Self::Or(mut a), f) => {
                a.push(f);
                Self::Or(a)
            }
            (f, Self::Or(mut b)) => {
                b.insert(0, f);
                Self::Or(b)
            }
            (a, b) => Self::Or(vec![a, b]),
        }
    }

    /// `self` does not hold.
    #[must_use]
    #[allow(clippy::should_implement_trait)] // `!filter` also works, via `std::ops::Not`
    pub fn not(self) -> Self {
        Self::Not(Box::new(self))
    }

    /// Whether `record` satisfies the filter — `true` only when it is
    /// definitely true under the SQL rules in the [module docs](self).
    ///
    /// A [`Related`](Filter::Related) node never matches: the domain resolves
    /// those before a layer runs.
    ///
    /// ```
    /// use ash_domain::{Filter, Record};
    ///
    /// let row = Record::from_iter([("done", false)]);
    /// assert!(Filter::eq("done", false).matches(&row));
    /// // `owner` is missing: the comparison is unknown, and so is its negation.
    /// assert!(!Filter::eq("owner", "alice").matches(&row));
    /// assert!(!Filter::eq("owner", "alice").not().matches(&row));
    /// assert!(Filter::is_null("owner").matches(&row));
    /// ```
    pub fn matches(&self, record: &Record) -> bool {
        self.eval(record) == Some(true)
    }

    /// Three-valued evaluation: `None` is SQL's *unknown*.
    fn eval(&self, record: &Record) -> Option<bool> {
        match self {
            Self::Compare {
                attribute,
                op,
                value,
            } => {
                let actual = present(record, attribute)?;
                if value.is_null() {
                    return None;
                }
                compare_values(actual, value).map(|ord| op.holds(ord))
            }
            Self::In { attribute, values } => {
                // An empty list is false even for a null attribute, as in SQL:
                // there is nothing the value could be equal to.
                if values.is_empty() {
                    return Some(false);
                }
                let actual = present(record, attribute)?;
                let mut unknown = false;
                for v in values {
                    match compare_values(actual, v) {
                        Some(Ordering::Equal) => return Some(true),
                        Some(_) => {}
                        None => unknown = true,
                    }
                }
                if unknown { None } else { Some(false) }
            }
            Self::IsNull { attribute } => Some(present(record, attribute).is_none()),
            Self::And(filters) => {
                let mut unknown = false;
                for f in filters {
                    match f.eval(record) {
                        Some(false) => return Some(false),
                        Some(true) => {}
                        None => unknown = true,
                    }
                }
                if unknown { None } else { Some(true) }
            }
            Self::Or(filters) => {
                let mut unknown = false;
                for f in filters {
                    match f.eval(record) {
                        Some(true) => return Some(true),
                        Some(false) => {}
                        None => unknown = true,
                    }
                }
                if unknown { None } else { Some(false) }
            }
            Self::Not(f) => f.eval(record).map(|b| !b),
            Self::Related { .. } => None,
        }
    }

    /// Every attribute this filter names, outside [`Related`](Filter::Related)
    /// nodes (whose attributes belong to another resource).
    pub(crate) fn attributes(&self) -> Vec<&str> {
        let mut out = Vec::new();
        self.collect_attributes(&mut out);
        out
    }

    fn collect_attributes<'a>(&'a self, out: &mut Vec<&'a str>) {
        match self {
            Self::Compare { attribute, .. }
            | Self::In { attribute, .. }
            | Self::IsNull { attribute } => out.push(attribute),
            Self::And(fs) | Self::Or(fs) => fs.iter().for_each(|f| f.collect_attributes(out)),
            Self::Not(f) => f.collect_attributes(out),
            Self::Related { .. } => {}
        }
    }

    /// Whether any [`Related`](Filter::Related) node remains in the tree.
    pub(crate) fn has_related(&self) -> bool {
        match self {
            Self::Related { .. } => true,
            Self::And(fs) | Self::Or(fs) => fs.iter().any(Filter::has_related),
            Self::Not(f) => f.has_related(),
            _ => false,
        }
    }
}

impl std::ops::Not for Filter {
    type Output = Filter;
    fn not(self) -> Filter {
        Filter::Not(Box::new(self))
    }
}

/// The attribute's value, or `None` if it is missing or `Null`.
fn present<'a>(record: &'a Record, attribute: &str) -> Option<&'a Value> {
    record.get(attribute).filter(|v| !v.is_null())
}

/// Order two non-null values of the same type; `None` if they are of different
/// types or have no order. Maps, lists and bytes compare for equality only.
fn compare_values(a: &Value, b: &Value) -> Option<Ordering> {
    if let Some(ord) = a.compare(b) {
        return Some(ord);
    }
    let same_type = std::mem::discriminant(a) == std::mem::discriminant(b);
    if same_type && matches!(a, Value::Map(_) | Value::List(_) | Value::Bytes(_)) {
        // Equal, or "different" without an order — enough for `=` / `<>` / `IN`.
        return Some(if a == b {
            Ordering::Equal
        } else {
            Ordering::Less
        });
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row() -> Record {
        Record::from_iter([
            ("title", Value::from("a")),
            ("priority", Value::Int(3)),
            ("owner", Value::Null),
        ])
    }

    #[test]
    fn comparisons() {
        let r = row();
        assert!(Filter::eq("title", "a").matches(&r));
        assert!(Filter::ne("title", "b").matches(&r));
        assert!(Filter::lt("priority", 4).matches(&r));
        assert!(Filter::lte("priority", 3).matches(&r));
        assert!(Filter::gt("priority", 2).matches(&r));
        assert!(Filter::gte("priority", 3).matches(&r));
        assert!(!Filter::gt("priority", 3).matches(&r));
    }

    #[test]
    fn nulls_and_mismatched_types_are_unknown() {
        let r = row();
        // A null or missing attribute: neither the comparison nor its negation.
        for f in [Filter::eq("owner", "x"), Filter::eq("missing", "x")] {
            assert!(!f.matches(&r));
            assert!(!f.clone().not().matches(&r));
        }
        // Comparing to Null is unknown even for `ne`.
        assert!(!Filter::ne("title", Value::Null).matches(&r));
        // A string against an int is unknown.
        assert!(!Filter::eq("priority", "3").matches(&r));
        assert!(!Filter::eq("priority", "3").not().matches(&r));
        assert!(Filter::is_null("owner").matches(&r));
        assert!(Filter::is_null("missing").matches(&r));
        assert!(!Filter::is_null("title").matches(&r));
    }

    #[test]
    fn three_valued_logic() {
        let r = row();
        let unknown = Filter::eq("owner", "x");
        // false AND unknown = false, so NOT(...) = true.
        assert!(
            Filter::eq("title", "b")
                .and(unknown.clone())
                .not()
                .matches(&r)
        );
        // true OR unknown = true.
        assert!(Filter::eq("title", "a").or(unknown.clone()).matches(&r));
        // true AND unknown = unknown, and so is its negation.
        let u = Filter::eq("title", "a").and(unknown);
        assert!(!u.matches(&r));
        assert!(!u.not().matches(&r));
        assert!(Filter::And(vec![]).matches(&r));
        assert!(!Filter::Or(vec![]).matches(&r));
    }

    #[test]
    fn in_lists() {
        let r = row();
        assert!(Filter::is_in("title", ["a", "b"]).matches(&r));
        assert!(!Filter::is_in("title", ["b"]).matches(&r));
        assert!(!Filter::is_in("title", Vec::<Value>::new()).matches(&r));
        // …even for a null attribute, so its negation matches.
        assert!(
            Filter::is_in("owner", Vec::<Value>::new())
                .not()
                .matches(&r)
        );
        // A null in the list makes a non-match unknown, as in SQL.
        let with_null = Filter::is_in("title", [Value::from("b"), Value::Null]);
        assert!(!with_null.matches(&r));
        assert!(!with_null.not().matches(&r));
    }

    #[test]
    fn and_or_flatten() {
        let f = Filter::eq("a", 1)
            .and(Filter::eq("b", 2))
            .and(Filter::eq("c", 3));
        assert!(matches!(&f, Filter::And(fs) if fs.len() == 3));
        let f = Filter::eq("a", 1)
            .or(Filter::eq("b", 2))
            .or(Filter::eq("c", 3));
        assert!(matches!(&f, Filter::Or(fs) if fs.len() == 3));
        assert_eq!(f.attributes(), vec!["a", "b", "c"]);
    }
}
