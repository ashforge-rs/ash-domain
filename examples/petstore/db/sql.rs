//! The SQL both databases share: table descriptions, and filters, sorting and
//! paging translated into statements.
//!
//! Values are always bound as parameters. Table and column names come only from
//! the [`Table`] lists below, so caller input never reaches the SQL text.

use std::marker::PhantomData;

use ash_domain::query::SortDirection;
use ash_domain::value::{Record, Value};
use ash_domain::{Error, Filter, Query, Result};
use sqlx::error::ErrorKind;
use sqlx::{ColumnIndex, Decode, Row, Type};

use super::layer::Driver;

// ── tables ───────────────────────────────────────────────────────────────────

/// What a column holds, and the [`Value`] it maps to. The SQL types named are
/// PostgreSQL's; `sqlite.sql` stores the same values in SQLite's.
#[derive(Clone, Copy, PartialEq)]
pub enum Kind {
    /// `BIGINT` ↔ `Value::Int`
    Int,
    /// `TEXT` ↔ `Value::Str`
    Text,
    /// `BOOLEAN` ↔ `Value::Bool`
    Bool,
    /// `BYTEA` ↔ `Value::Bytes`
    Bytes,
    /// `JSONB` ↔ `Value::Map` / `Value::List`
    Json,
    /// `TIMESTAMPTZ` ↔ an RFC 3339 `Value::Str`
    Timestamp,
    /// `TIMESTAMPTZ` ↔ `Value::Int` milliseconds since the Unix epoch
    Millis,
}

/// A table the layer serves: the resource stored in it, and the columns it may
/// name in SQL.
pub struct Table {
    pub resource: &'static str,
    pub name: &'static str,
    pub columns: &'static [(&'static str, Kind)],
}

pub const PET: Table = Table {
    resource: "pet",
    name: "pet",
    columns: &[
        ("id", Kind::Int),
        ("name", Kind::Text),
        ("category", Kind::Json),
        ("photo_urls", Kind::Json),
        ("tags", Kind::Json),
        ("status", Kind::Text),
    ],
};

/// Every table of the store. The schema scripts create them.
pub const TABLES: &[Table] = &[
    PET,
    Table {
        resource: "pet_image",
        name: "pet_image",
        columns: &[
            ("id", Kind::Int),
            ("pet_id", Kind::Int),
            ("metadata", Kind::Text),
            ("content", Kind::Bytes),
        ],
    },
    Table {
        resource: "order",
        name: "orders",
        columns: &[
            ("id", Kind::Int),
            ("pet_id", Kind::Int),
            ("quantity", Kind::Int),
            ("ship_date", Kind::Timestamp),
            ("status", Kind::Text),
            ("complete", Kind::Bool),
        ],
    },
    Table {
        resource: "user",
        name: "users",
        columns: &[
            ("id", Kind::Int),
            ("username", Kind::Text),
            ("first_name", Kind::Text),
            ("last_name", Kind::Text),
            ("email", Kind::Text),
            ("password", Kind::Text),
            ("phone", Kind::Text),
            ("user_status", Kind::Int),
        ],
    },
    // Not a domain resource: only the outbox writes here.
    Table {
        resource: "events",
        name: "events",
        columns: &[
            ("id", Kind::Int),
            ("resource", Kind::Text),
            ("resource_id", Kind::Int),
            ("action", Kind::Text),
            ("kind", Kind::Text),
            ("actor", Kind::Json),
            ("payload", Kind::Json),
            ("occurred_at", Kind::Millis),
        ],
    },
];

/// The columns of the inventory query, which reads no table of its own.
pub const STATUS_COUNTS: Table = Table {
    resource: "status_count",
    name: "pet",
    columns: &[("status", Kind::Text), ("count", Kind::Int)],
};

impl Table {
    /// The column called `name`. Every column name in the SQL comes from here.
    pub fn column(&self, name: &str) -> Result<(&'static str, Kind)> {
        self.columns
            .iter()
            .copied()
            .find(|(column, _)| *column == name)
            .ok_or_else(|| Error::Unsupported(format!("`{}` has no column `{name}`", self.name)))
    }
}

/// The select list of `table`.
pub fn select_list<D: Driver>(table: &Table) -> String {
    let columns: Vec<_> = table
        .columns
        .iter()
        .map(|&(name, kind)| D::select_expr(kind, name))
        .collect();
    columns.join(", ")
}

/// Read a row of `table`. The drivers select every column as one of four Rust
/// types, whichever database it is.
pub fn decode<'r, R>(table: &Table, row: &'r R) -> Result<Record>
where
    R: Row,
    &'static str: ColumnIndex<R>,
    Option<i64>: Decode<'r, R::Database> + Type<R::Database>,
    Option<String>: Decode<'r, R::Database> + Type<R::Database>,
    Option<bool>: Decode<'r, R::Database> + Type<R::Database>,
    Option<Vec<u8>>: Decode<'r, R::Database> + Type<R::Database>,
{
    let mut record = Record::new();
    for &(name, kind) in table.columns {
        let value = match kind {
            Kind::Int | Kind::Millis => {
                Value::from(row.try_get::<Option<i64>, _>(name).map_err(db)?)
            }
            Kind::Text | Kind::Timestamp => {
                Value::from(row.try_get::<Option<String>, _>(name).map_err(db)?)
            }
            Kind::Bool => Value::from(row.try_get::<Option<bool>, _>(name).map_err(db)?),
            Kind::Bytes => Value::from(row.try_get::<Option<Vec<u8>>, _>(name).map_err(db)?),
            Kind::Json => match row.try_get::<Option<String>, _>(name).map_err(db)? {
                Some(text) => {
                    let json = serde_json::from_str(&text)
                        .map_err(|e| Error::Serialization(format!("column `{name}`: {e}")))?;
                    from_json(json)
                }
                None => Value::Null,
            },
        };
        record.insert(name, value);
    }
    Ok(record)
}

// ── values ↔ JSON ────────────────────────────────────────────────────────────

/// A [`Value`] as plain JSON. (`Value`'s own `Serialize` keeps the variant
/// names, which is not what belongs in a `JSONB` column.) Bytes are summarised
/// by their size: nothing here needs them inside JSON.
pub fn to_json(value: &Value) -> serde_json::Value {
    use serde_json::Value as Json;
    match value {
        Value::Null => Json::Null,
        Value::Bool(b) => Json::from(*b),
        Value::Int(n) | Value::Timestamp(n) => Json::from(*n),
        Value::Float(f) => Json::from(*f),
        Value::Str(s) => Json::from(s.as_str()),
        Value::Bytes(b) => serde_json::json!({ "bytes": b.len() }),
        Value::Map(map) => Json::Object(map.iter().map(|(k, v)| (k.clone(), to_json(v))).collect()),
        Value::List(items) => Json::Array(items.iter().map(to_json).collect()),
    }
}

fn from_json(json: serde_json::Value) -> Value {
    use serde_json::Value as Json;
    match json {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(b),
        Json::Number(n) => match n.as_i64() {
            Some(i) => Value::Int(i),
            None => Value::Float(n.as_f64().unwrap_or(f64::NAN)),
        },
        Json::String(s) => Value::Str(s),
        Json::Array(items) => Value::List(items.into_iter().map(from_json).collect()),
        Json::Object(map) => Value::Map(map.into_iter().map(|(k, v)| (k, from_json(v))).collect()),
    }
}

// ── parameters ───────────────────────────────────────────────────────────────

pub enum Param {
    Int(i64),
    Text(String),
    Bool(bool),
    Bytes(Vec<u8>),
}

/// Bind a list of [`Param`]s to a query of either database.
macro_rules! bind_all {
    ($sql:expr, $params:expr) => {
        $params
            .into_iter()
            .fold(sqlx::query($sql), |query, param| match param {
                $crate::db::sql::Param::Int(v) => query.bind(v),
                $crate::db::sql::Param::Text(v) => query.bind(v),
                $crate::db::sql::Param::Bool(v) => query.bind(v),
                $crate::db::sql::Param::Bytes(v) => query.bind(v),
            })
    };
}
pub(super) use bind_all;

/// Parameters to bind, numbered in the order they are added.
pub struct Binds<D> {
    params: Vec<Param>,
    driver: PhantomData<D>,
}

impl<D: Driver> Binds<D> {
    pub fn new() -> Self {
        Self {
            params: Vec::new(),
            driver: PhantomData,
        }
    }

    pub fn into_params(self) -> Vec<Param> {
        self.params
    }

    /// The SQL for `value` as a `kind` column, or `None` if the types differ.
    fn placeholder(&mut self, kind: Kind, value: &Value) -> Option<String> {
        let param = match (kind, value) {
            (Kind::Int | Kind::Millis, Value::Int(n)) => Param::Int(*n),
            (Kind::Text | Kind::Timestamp, Value::Str(s)) => Param::Text(s.clone()),
            (Kind::Bool, Value::Bool(b)) => Param::Bool(*b),
            (Kind::Bytes, Value::Bytes(b)) => Param::Bytes(b.to_vec()),
            (Kind::Json, Value::Map(_) | Value::List(_)) => Param::Text(to_json(value).to_string()),
            _ => return None,
        };
        self.params.push(param);
        Some(D::placeholder(kind, self.params.len()))
    }

    /// A value to compare against. A null, or a value of another type, becomes
    /// `NULL`, so the comparison is *unknown*, as [`Filter`] specifies. JSON
    /// documents have no order, so comparing them is unknown too.
    pub fn compare(&mut self, kind: Kind, value: &Value) -> String {
        match kind {
            Kind::Json => None,
            _ => self.placeholder(kind, value),
        }
        .unwrap_or_else(|| "NULL".into())
    }

    /// A value to store. Unlike a comparison, a type mismatch is an error.
    pub fn store(&mut self, column: &str, kind: Kind, value: &Value) -> Result<String> {
        if value.is_null() {
            return Ok("NULL".into());
        }
        self.placeholder(kind, value)
            .ok_or_else(|| Error::invalid_field(column, format!("wrong type for `{column}`")))
    }
}

// ── filters, sorting and paging ──────────────────────────────────────────────

/// Translate a [`Filter`] into a SQL condition.
pub fn condition<D: Driver>(
    table: &Table,
    filter: &Filter,
    binds: &mut Binds<D>,
) -> Result<String> {
    let join = |filters: &[Filter], op: &str, binds: &mut Binds<D>| -> Result<String> {
        let parts = filters
            .iter()
            .map(|f| condition(table, f, binds).map(|sql| format!("({sql})")))
            .collect::<Result<Vec<_>>>()?;
        Ok(parts.join(op))
    };
    Ok(match filter {
        Filter::Compare {
            attribute,
            op,
            value,
        } => {
            let (column, kind) = table.column(attribute)?;
            format!("{column} {} {}", op.as_sql(), binds.compare(kind, value))
        }
        Filter::In { values, .. } if values.is_empty() => "FALSE".into(),
        Filter::In { attribute, values } => {
            let (column, kind) = table.column(attribute)?;
            let marks: Vec<_> = values.iter().map(|v| binds.compare(kind, v)).collect();
            format!("{column} IN ({})", marks.join(", "))
        }
        Filter::IsNull { attribute } => format!("{} IS NULL", table.column(attribute)?.0),
        Filter::And(fs) if fs.is_empty() => "TRUE".into(),
        Filter::And(fs) => join(fs, " AND ", binds)?,
        Filter::Or(fs) if fs.is_empty() => "FALSE".into(),
        Filter::Or(fs) => join(fs, " OR ", binds)?,
        Filter::Not(f) => format!("NOT ({})", condition(table, f, binds)?),
        // The domain resolves relationship filters before a layer runs.
        Filter::Related { .. } => {
            return Err(Error::Unsupported("unresolved relationship filter".into()));
        }
    })
}

/// A sortable column. JSON documents have no order the domain agrees with.
fn sort_column(table: &Table, attribute: &str) -> Result<(&'static str, Kind)> {
    match table.column(attribute)? {
        (column, Kind::Json) => Err(Error::Unsupported(format!(
            "cannot sort by the JSON column `{column}`"
        ))),
        column => Ok(column),
    }
}

/// The keyset condition for "rows after the cursor": past it on the first sort
/// key, or tied there and past it on the second, and so on. Nulls sort first
/// ascending and last descending, and a cursor may hold one.
fn after_cursor<D: Driver>(
    table: &Table,
    query: &Query,
    binds: &mut Binds<D>,
) -> Result<Option<String>> {
    let Some(cursor) = &query.after else {
        return Ok(None);
    };
    let keys: Vec<_> = query.sort.iter().zip(cursor.keys()).collect();
    let mut branches = Vec::new();
    for (i, (key, value)) in keys.iter().enumerate() {
        let mut terms = Vec::new();
        for (tied, tied_value) in &keys[..i] {
            let (column, kind) = sort_column(table, &tied.attribute)?;
            terms.push(if tied_value.is_null() {
                format!("{column} IS NULL")
            } else {
                format!("{column} = {}", binds.compare(kind, tied_value))
            });
        }
        let (column, kind) = sort_column(table, &key.attribute)?;
        terms.push(match (key.direction, value.is_null()) {
            (SortDirection::Ascending, true) => format!("{column} IS NOT NULL"),
            (SortDirection::Ascending, false) => {
                format!("{column} > {}", binds.compare(kind, value))
            }
            // Nothing sorts after a null when descending.
            (SortDirection::Descending, true) => "FALSE".into(),
            (SortDirection::Descending, false) => format!(
                "({column} < {} OR {column} IS NULL)",
                binds.compare(kind, value)
            ),
        });
        branches.push(format!("({})", terms.join(" AND ")));
    }
    Ok(Some(branches.join(" OR ")))
}

/// Build the whole `SELECT`: filter, cursor, order, offset, limit.
pub fn select<D: Driver>(table: &Table, query: &Query) -> Result<(String, Vec<Param>)> {
    let mut binds = Binds::<D>::new();
    let mut sql = format!("SELECT {} FROM {}", select_list::<D>(table), table.name);

    let mut conditions = Vec::new();
    if let Some(filter) = &query.filter {
        conditions.push(condition(table, filter, &mut binds)?);
    }
    conditions.extend(after_cursor(table, query, &mut binds)?);
    if !conditions.is_empty() {
        let conditions: Vec<_> = conditions.iter().map(|c| format!("({c})")).collect();
        sql.push_str(&format!(" WHERE {}", conditions.join(" AND ")));
    }

    if !query.sort.is_empty() {
        let keys = query
            .sort
            .iter()
            .map(|key| {
                let (column, _) = sort_column(table, &key.attribute)?;
                let direction = match key.direction {
                    SortDirection::Ascending => "ASC NULLS FIRST",
                    SortDirection::Descending => "DESC NULLS LAST",
                };
                // Qualified, so it means the column and not the converted
                // output of the same name.
                Ok(format!("{}.{column} {direction}", table.name))
            })
            .collect::<Result<Vec<_>>>()?;
        sql.push_str(&format!(" ORDER BY {}", keys.join(", ")));
    }

    // Integers, so formatting them into the SQL is safe.
    // An offset needs a limit before it in SQLite.
    match (query.limit, query.offset) {
        (Some(limit), None) => sql.push_str(&format!(" LIMIT {limit}")),
        (Some(limit), Some(offset)) => sql.push_str(&format!(" LIMIT {limit} OFFSET {offset}")),
        (None, Some(offset)) => {
            sql.push_str(&format!(" LIMIT {} OFFSET {offset}", D::NO_LIMIT));
        }
        (None, None) => {}
    }
    Ok((sql, binds.into_params()))
}

// ── errors ───────────────────────────────────────────────────────────────────

pub fn db(e: sqlx::Error) -> Error {
    Error::data_layer_from("database", e)
}

/// Turn the database refusing a statement into the matching domain error, so a
/// caller sees "conflict" or "invalid" instead of a server fault.
pub fn refusal<D: Driver>(table: &Table, deleting: bool, e: sqlx::Error) -> Error {
    let Some(refused) = e.as_database_error() else {
        return db(e);
    };
    let kind = refused.kind();
    let malformed = refused.code().is_some_and(|code| D::is_malformed(&code));
    let conflict = |message: &str| Error::Conflict {
        resource: table.resource.to_string(),
        message: message.to_string(),
    };
    match kind {
        ErrorKind::UniqueViolation => conflict("a row with this key already exists"),
        ErrorKind::ForeignKeyViolation if deleting => {
            conflict("other rows still refer to this one")
        }
        ErrorKind::ForeignKeyViolation => Error::invalid("refers to a row that does not exist"),
        ErrorKind::NotNullViolation | ErrorKind::CheckViolation => {
            Error::invalid("a required value is missing or out of range")
        }
        _ if malformed => Error::invalid("a value is malformed"),
        _ => db(e),
    }
}
