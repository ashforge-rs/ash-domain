//! An in-memory [`DataLayer`] — the default reference backend.
//!
//! Records live in a shared, `Mutex`-guarded map (resource → primary-key →
//! record). It is a plain, non-transactional layer: a clean reference for
//! implementing the [`DataLayer`] trait. State does not survive process exit.
//!
//! It applies the whole [`Query`] contract in process: the
//! [`filter`](Query::filter) (via [`Filter::matches`](crate::Filter::matches)),
//! then [`sort`](Query::sort) and [`after`](Query::after), then
//! [`offset`](Query::offset), then [`limit`](Query::limit). A layer over a store
//! with no query language of its own can follow the same recipe.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::datalayer::DataLayer;
use crate::error::{Error, Result};
use crate::query::{Query, SortDirection};
use crate::value::{Record, Value, value_key};

/// One resource's rows, keyed by the string form of their primary key.
#[derive(Default)]
struct Table {
    /// The primary-key attribute, learned from the first `create`.
    pk: String,
    rows: HashMap<String, Record>,
}

/// resource name → table
type Tables = HashMap<String, Table>;

/// An in-memory data layer.
#[derive(Default, Clone)]
pub struct InMemoryDataLayer {
    tables: Arc<Mutex<Tables>>,
}

impl InMemoryDataLayer {
    /// Create an empty data layer.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl DataLayer for InMemoryDataLayer {
    async fn create(&self, resource: &str, pk: &str, record: Record) -> Result<Record> {
        let mut tables = self.tables.lock().expect("data layer mutex poisoned");
        create_in(&mut tables, resource, pk, record)
    }

    async fn read(&self, query: &Query) -> Result<Vec<Record>> {
        if query
            .filter
            .as_ref()
            .is_some_and(crate::Filter::has_related)
        {
            return Err(Error::Unsupported(
                "the in-memory layer does not resolve Filter::Related; read through the Domain"
                    .into(),
            ));
        }
        let tables = self.tables.lock().expect("data layer mutex poisoned");
        Ok(read_in(&tables, query))
    }

    async fn get(&self, resource: &str, _pk: &str, id: &Value) -> Result<Option<Record>> {
        let tables = self.tables.lock().expect("data layer mutex poisoned");
        Ok(get_in(&tables, resource, id))
    }

    async fn update(
        &self,
        resource: &str,
        _pk: &str,
        id: &Value,
        changes: &Record,
    ) -> Result<Record> {
        let mut tables = self.tables.lock().expect("data layer mutex poisoned");
        update_in(&mut tables, resource, id, changes)
    }

    async fn update_versioned(
        &self,
        resource: &str,
        _pk: &str,
        id: &Value,
        changes: &Record,
        version_attribute: &str,
        expected: &Value,
    ) -> Result<Record> {
        // The compare and the write happen under one mutex acquisition, so no
        // other writer can slip between them — the atomicity `update_versioned` requires.
        let mut tables = self.tables.lock().expect("data layer mutex poisoned");
        let key = value_key(id);
        let table = tables
            .get_mut(resource)
            .ok_or_else(|| Error::NotFound(format!("{resource}/{key}")))?;
        let record = table
            .rows
            .get_mut(&key)
            .ok_or_else(|| Error::NotFound(format!("{resource}/{key}")))?;
        let current = record.get(version_attribute);
        if current != Some(expected) {
            return Err(Error::Conflict {
                resource: resource.to_string(),
                message: format!(
                    "row {key} was read at {version_attribute} {expected:?} but is now at {current:?}"
                ),
            });
        }
        for (field, value) in changes.iter() {
            record.insert(field.clone(), value.clone());
        }
        Ok(record.clone())
    }

    async fn destroy(&self, resource: &str, _pk: &str, id: &Value) -> Result<()> {
        let mut tables = self.tables.lock().expect("data layer mutex poisoned");
        destroy_in(&mut tables, resource, id);
        Ok(())
    }
}

// ── table operations ─────────────────────────────────────────────────────────

fn create_in(tables: &mut Tables, resource: &str, pk: &str, record: Record) -> Result<Record> {
    let key = record
        .get(pk)
        .map(value_key)
        .ok_or_else(|| Error::invalid(format!("record is missing primary key `{pk}`")))?;
    let table = tables.entry(resource.to_string()).or_default();
    if table.pk.is_empty() {
        table.pk = pk.to_string();
    }
    if table.rows.contains_key(&key) {
        return Err(Error::invalid(format!(
            "record `{key}` already exists in `{resource}`"
        )));
    }
    table.rows.insert(key, record.clone());
    Ok(record)
}

fn read_in(tables: &Tables, query: &Query) -> Vec<Record> {
    let Some(table) = tables.get(&query.resource) else {
        return Vec::new();
    };
    let matches = |r: &&Record| query.filter.as_ref().is_none_or(|f| f.matches(r));
    // A filter that pins the primary key to a set of values (a `get`, a
    // key-set load) is answered by lookups instead of a scan. The full filter
    // is still checked on each row found.
    let records: Vec<Record> = match key_set(query.filter.as_ref(), &table.pk) {
        Some(keys) => {
            let mut seen = std::collections::HashSet::new();
            keys.iter()
                .map(value_key)
                .filter(|k| seen.insert(k.clone()))
                .filter_map(|k| table.rows.get(&k))
                .filter(matches)
                .cloned()
                .collect()
        }
        None => table.rows.values().filter(matches).cloned().collect(),
    };
    apply(query, records)
}

/// The values a filter pins the primary key to, if it does: `pk IN (…)`, alone
/// or as one conjunct of an `AND`.
fn key_set<'a>(filter: Option<&'a crate::Filter>, pk: &str) -> Option<&'a [Value]> {
    use crate::Filter;
    match filter? {
        Filter::In { attribute, values } if attribute == pk => Some(values),
        Filter::And(fs) => fs.iter().find_map(|f| key_set(Some(f), pk)),
        _ => None,
    }
}

fn get_in(tables: &Tables, resource: &str, id: &Value) -> Option<Record> {
    tables
        .get(resource)
        .and_then(|t| t.rows.get(&value_key(id)))
        .cloned()
}

fn update_in(tables: &mut Tables, resource: &str, id: &Value, changes: &Record) -> Result<Record> {
    let key = value_key(id);
    let table = tables
        .get_mut(resource)
        .ok_or_else(|| Error::NotFound(format!("{resource}/{key}")))?;
    let record = table
        .rows
        .get_mut(&key)
        .ok_or_else(|| Error::NotFound(format!("{resource}/{key}")))?;
    for (field, value) in changes.iter() {
        record.insert(field.clone(), value.clone());
    }
    Ok(record.clone())
}

fn destroy_in(tables: &mut Tables, resource: &str, id: &Value) {
    if let Some(table) = tables.get_mut(resource) {
        table.rows.remove(&value_key(id));
    }
}

// ── applying the query contract ───────────────────────────────────────────────

/// Apply the rest of the query to the already-filtered `records`: order and
/// resume, then offset, then the row bound.
fn apply(query: &Query, mut records: Vec<Record>) -> Vec<Record> {
    records = apply_core_order(query, records);
    if let Some(offset) = query.offset {
        let offset = (offset as usize).min(records.len());
        records.drain(..offset);
    }
    if let Some(limit) = query.limit {
        records.truncate(limit as usize);
    }
    records
}

/// Ascending order of two sort values. A null (or absent) value comes before
/// every other, as [`Query::sort`] specifies, so the order is total.
fn sort_order(a: Option<&Value>, b: Option<&Value>) -> Ordering {
    let a = a.filter(|v| !v.is_null());
    let b = b.filter(|v| !v.is_null());
    match (a, b) {
        (Some(x), Some(y)) => x.compare(y).unwrap_or(Ordering::Equal),
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
    }
}

/// Apply the sort order (`Query::sort`) and resume cursor (`Query::after`).
/// `Query::offset` is applied by the caller, after this — it counts rows of the
/// order established here. The domain has already checked that each key names
/// a declared attribute and that the cursor's width matches.
fn apply_core_order(query: &Query, mut records: Vec<Record>) -> Vec<Record> {
    if query.sort.is_empty() {
        return records;
    }
    // Compound order in one pass: compare key by key, first key primary, and
    // fall through to the next only on a tie.
    records.sort_by(|a, b| {
        for key in &query.sort {
            let ord = sort_order(a.get(&key.attribute), b.get(&key.attribute));
            let ord = match key.direction {
                SortDirection::Ascending => ord,
                SortDirection::Descending => ord.reverse(),
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });

    // Keyset resume: keep only the rows that fall strictly after the cursor in
    // the order just applied — a lexicographic comparison across the same keys.
    if let Some(cursor) = &query.after {
        let bound = cursor.keys();
        debug_assert_eq!(
            bound.len(),
            query.sort.len(),
            "cursor width is validated against the sort order by the domain"
        );
        records.retain(|r| {
            for (key, after) in query.sort.iter().zip(bound) {
                let ord = sort_order(r.get(&key.attribute), Some(after));
                let ord = match key.direction {
                    SortDirection::Ascending => ord,
                    SortDirection::Descending => ord.reverse(),
                };
                match ord {
                    // Strictly past the cursor on this key: keep it.
                    Ordering::Greater => return true,
                    // Strictly before: it belongs to a previous page.
                    Ordering::Less => return false,
                    // Tied on this key — the next one decides.
                    Ordering::Equal => {}
                }
            }
            // Equal on every key: this *is* the cursor row, already returned.
            false
        });
    }
    records
}
