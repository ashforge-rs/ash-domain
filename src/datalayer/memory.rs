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

/// resource name → (primary-key string → record)
type Tables = HashMap<String, HashMap<String, Record>>;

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
    if table.contains_key(&key) {
        return Err(Error::invalid(format!(
            "record `{key}` already exists in `{resource}`"
        )));
    }
    table.insert(key, record.clone());
    Ok(record)
}

fn read_in(tables: &Tables, query: &Query) -> Vec<Record> {
    let records: Vec<Record> = tables
        .get(&query.resource)
        .map(|t| t.values().cloned().collect())
        .unwrap_or_default();
    apply(query, records)
}

fn get_in(tables: &Tables, resource: &str, id: &Value) -> Option<Record> {
    tables
        .get(resource)
        .and_then(|t| t.get(&value_key(id)))
        .cloned()
}

fn update_in(tables: &mut Tables, resource: &str, id: &Value, changes: &Record) -> Result<Record> {
    let key = value_key(id);
    let table = tables
        .get_mut(resource)
        .ok_or_else(|| Error::NotFound(format!("{resource}/{key}")))?;
    let record = table
        .get_mut(&key)
        .ok_or_else(|| Error::NotFound(format!("{resource}/{key}")))?;
    for (field, value) in changes.iter() {
        record.insert(field.clone(), value.clone());
    }
    Ok(record.clone())
}

fn destroy_in(tables: &mut Tables, resource: &str, id: &Value) {
    if let Some(table) = tables.get_mut(resource) {
        table.remove(&value_key(id));
    }
}

// ── applying the query contract ───────────────────────────────────────────────

/// Apply the query to `records`: filter, then order and resume, then offset,
/// then the row bound.
fn apply(query: &Query, mut records: Vec<Record>) -> Vec<Record> {
    if let Some(filter) = &query.filter {
        records.retain(|r| filter.matches(r));
    }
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
            let ord = match (a.get(&key.attribute), b.get(&key.attribute)) {
                (Some(x), Some(y)) => x.compare(y).unwrap_or(Ordering::Equal),
                // An absent value sorts before a present one, consistently in
                // both directions so the order stays a total one.
                (None, Some(_)) => Ordering::Less,
                (Some(_), None) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            };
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
                let ord = match r.get(&key.attribute) {
                    Some(v) => v.compare(after).unwrap_or(Ordering::Equal),
                    None => Ordering::Less,
                };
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
