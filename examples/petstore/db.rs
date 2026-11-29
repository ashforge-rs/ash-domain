//! PostgreSQL: a [`DataLayer`] driven by table descriptions, a [`Store`] with
//! real transactions, and the two reads the generic layer can't express.
//!
//! Values are always bound as parameters. Table and column names come only from
//! the [`Table`] lists below, so caller input never reaches the SQL text.

use std::ops::{Deref, DerefMut};
use std::str::FromStr;

use ash_domain::query::SortDirection;
use ash_domain::value::{Record, Value};
use ash_domain::{
    Context, DataLayer, Error, Filter, Query, Result, Store, Transaction, TypedQuery, async_trait,
};
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgArguments, PgConnectOptions, PgPoolOptions, PgRow};
use sqlx::{PgConnection, PgPool, Postgres, Row};
use tokio::sync::{Mutex, MutexGuard};

use crate::domain::{Pet, StatusCount};

// ── tables ───────────────────────────────────────────────────────────────────

/// What a column holds, and the [`Value`] it maps to.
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

const PET: Table = Table {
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

/// Every table of the store. `schema.sql` creates them.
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

impl Table {
    /// The column called `name`. Every column name in the SQL comes from here.
    fn column(&self, name: &str) -> Result<(&'static str, Kind)> {
        self.columns
            .iter()
            .copied()
            .find(|(column, _)| *column == name)
            .ok_or_else(|| Error::Unsupported(format!("`{}` has no column `{name}`", self.name)))
    }

    /// The select list, converting each column to a type [`Table::decode`] reads.
    fn select_list(&self) -> String {
        let columns: Vec<_> = self
            .columns
            .iter()
            .map(|&(name, kind)| match kind {
                Kind::Json => format!("{name}::text AS {name}"),
                Kind::Timestamp => format!(
                    "to_char({name} AT TIME ZONE 'UTC', \
                     'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS {name}"
                ),
                Kind::Millis => {
                    format!("(extract(epoch FROM {name}) * 1000)::bigint AS {name}")
                }
                _ => name.to_string(),
            })
            .collect();
        columns.join(", ")
    }

    fn decode(&self, row: &PgRow) -> Result<Record> {
        let mut record = Record::new();
        for &(name, kind) in self.columns {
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

// ── SQL building ─────────────────────────────────────────────────────────────

enum Param {
    Int(i64),
    Text(String),
    Bool(bool),
    Bytes(Vec<u8>),
}

/// Parameters to bind, in `$1`, `$2`, … order.
#[derive(Default)]
struct Binds(Vec<Param>);

impl Binds {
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
        self.0.push(param);
        let n = self.0.len();
        Some(match kind {
            Kind::Json => format!("${n}::text::jsonb"),
            Kind::Timestamp => format!("${n}::text::timestamptz"),
            Kind::Millis => format!("to_timestamp(${n}::bigint / 1000.0)"),
            _ => format!("${n}"),
        })
    }

    /// A value to compare against. A null, or a value of another type, becomes
    /// `NULL`, so the comparison is *unknown*, as [`Filter`] specifies. JSON
    /// documents have no order, so comparing them is unknown too.
    fn compare(&mut self, kind: Kind, value: &Value) -> String {
        match kind {
            Kind::Json => None,
            _ => self.placeholder(kind, value),
        }
        .unwrap_or_else(|| "NULL".into())
    }

    /// A value to store. Unlike a comparison, a type mismatch is an error.
    fn store(&mut self, column: &str, kind: Kind, value: &Value) -> Result<String> {
        if value.is_null() {
            return Ok("NULL".into());
        }
        self.placeholder(kind, value)
            .ok_or_else(|| Error::invalid_field(column, format!("wrong type for `{column}`")))
    }

    fn query(self, sql: &str) -> sqlx::query::Query<'_, Postgres, PgArguments> {
        self.0
            .into_iter()
            .fold(sqlx::query(sql), |query, param| match param {
                Param::Int(v) => query.bind(v),
                Param::Text(v) => query.bind(v),
                Param::Bool(v) => query.bind(v),
                Param::Bytes(v) => query.bind(v),
            })
    }
}

/// Translate a [`Filter`] into a SQL condition.
fn condition(table: &Table, filter: &Filter, binds: &mut Binds) -> Result<String> {
    let join = |filters: &[Filter], op: &str, binds: &mut Binds| -> Result<String> {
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
fn after_cursor(table: &Table, query: &Query, binds: &mut Binds) -> Result<Option<String>> {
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
fn select(table: &Table, query: &Query) -> Result<(String, Binds)> {
    let mut binds = Binds::default();
    let mut sql = format!("SELECT {} FROM {}", table.select_list(), table.name);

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
    if let Some(limit) = query.limit {
        sql.push_str(&format!(" LIMIT {limit}"));
    }
    if let Some(offset) = query.offset {
        sql.push_str(&format!(" OFFSET {offset}"));
    }
    Ok((sql, binds))
}

// ── errors ───────────────────────────────────────────────────────────────────

fn db(e: sqlx::Error) -> Error {
    Error::data_layer_from("postgres", e)
}

/// Turn the database refusing a write into the matching domain error, so a
/// caller sees "conflict" or "invalid" instead of a server fault.
fn write_error(table: &Table, deleting: bool, e: sqlx::Error) -> Error {
    let code = e
        .as_database_error()
        .and_then(|d| d.code())
        .unwrap_or_default()
        .into_owned();
    let conflict = |message: &str| Error::Conflict {
        resource: table.resource.to_string(),
        message: message.to_string(),
    };
    match code.as_str() {
        "23505" => conflict("a row with this key already exists"),
        "23503" if deleting => conflict("other rows still refer to this one"),
        "23503" => Error::invalid("refers to a row that does not exist"),
        "23502" | "23514" => Error::invalid("a required value is missing or out of range"),
        // Class 22: the value itself is malformed, such as a bad date.
        code if code.starts_with("22") => Error::invalid("a value is malformed"),
        _ => db(e),
    }
}

// ── the layer ────────────────────────────────────────────────────────────────

/// Where the layer's statements run: on any pooled connection, or all on the
/// one connection of an open transaction.
enum Source {
    Pool(PgPool),
    Txn(Mutex<sqlx::Transaction<'static, Postgres>>),
}

enum Conn<'a> {
    Pooled(PoolConnection<Postgres>),
    Txn(MutexGuard<'a, sqlx::Transaction<'static, Postgres>>),
}

impl Deref for Conn<'_> {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        match self {
            Conn::Pooled(conn) => conn,
            Conn::Txn(txn) => txn,
        }
    }
}

impl DerefMut for Conn<'_> {
    fn deref_mut(&mut self) -> &mut PgConnection {
        match self {
            Conn::Pooled(conn) => conn,
            Conn::Txn(txn) => txn,
        }
    }
}

/// The [`DataLayer`] over PostgreSQL, both bare and inside a transaction.
pub struct PgLayer {
    source: Source,
    tables: &'static [Table],
}

impl PgLayer {
    async fn conn(&self) -> Result<Conn<'_>> {
        Ok(match &self.source {
            Source::Pool(pool) => Conn::Pooled(pool.acquire().await.map_err(db)?),
            Source::Txn(txn) => Conn::Txn(txn.lock().await),
        })
    }

    fn table(&self, resource: &str) -> Result<&'static Table> {
        self.tables
            .iter()
            .find(|t| t.resource == resource)
            .ok_or_else(|| Error::Unsupported(format!("no table for resource `{resource}`")))
    }

    /// `UPDATE … RETURNING` the row, if `id` exists and (when given) still holds
    /// the expected version. One statement, so check and write are atomic.
    async fn update_row(
        &self,
        table: &Table,
        pk: &str,
        id: &Value,
        changes: &Record,
        expected: Option<(&str, &Value)>,
    ) -> Result<Option<Record>> {
        let mut binds = Binds::default();
        let mut sets = Vec::new();
        for (name, value) in changes.iter() {
            let (column, kind) = table.column(name)?;
            sets.push(format!("{column} = {}", binds.store(column, kind, value)?));
        }
        let (pk, kind) = table.column(pk)?;
        let mut filter = format!("{pk} = {}", binds.compare(kind, id));
        if let Some((attribute, value)) = expected {
            let (column, kind) = table.column(attribute)?;
            filter.push_str(&format!(" AND {column} = {}", binds.compare(kind, value)));
        }
        let sql = format!(
            "UPDATE {} SET {} WHERE {filter} RETURNING {}",
            table.name,
            sets.join(", "),
            table.select_list()
        );
        let row = binds
            .query(&sql)
            .fetch_optional(&mut *self.conn().await?)
            .await
            .map_err(|e| write_error(table, false, e))?;
        row.map(|row| table.decode(&row)).transpose()
    }
}

fn not_found(resource: &str, id: &Value) -> Error {
    Error::NotFound(format!("{resource}/{}", to_json(id)))
}

#[async_trait]
impl DataLayer for PgLayer {
    /// Insert the columns `record` carries and return the stored row, so a
    /// database default (such as the event id) comes back with it.
    async fn create(&self, resource: &str, _pk: &str, record: Record) -> Result<Record> {
        let table = self.table(resource)?;
        let mut binds = Binds::default();
        let mut columns = Vec::new();
        let mut marks = Vec::new();
        for (name, value) in record.iter() {
            let (column, kind) = table.column(name)?;
            columns.push(column);
            marks.push(binds.store(column, kind, value)?);
        }
        let sql = format!(
            "INSERT INTO {} ({}) VALUES ({}) RETURNING {}",
            table.name,
            columns.join(", "),
            marks.join(", "),
            table.select_list()
        );
        let row = binds
            .query(&sql)
            .fetch_one(&mut *self.conn().await?)
            .await
            .map_err(|e| write_error(table, false, e))?;
        table.decode(&row)
    }

    // `create_many` keeps its default, one `create` per row. The domain calls it
    // inside a transaction, which is what makes a batch all-or-nothing.

    async fn read(&self, query: &Query) -> Result<Vec<Record>> {
        let table = self.table(&query.resource)?;
        let (sql, binds) = select(table, query)?;
        let rows = binds
            .query(&sql)
            .fetch_all(&mut *self.conn().await?)
            .await
            // A malformed value in a filter is the caller's mistake too.
            .map_err(|e| write_error(table, false, e))?;
        rows.iter().map(|row| table.decode(row)).collect()
    }

    async fn get(&self, resource: &str, pk: &str, id: &Value) -> Result<Option<Record>> {
        let mut query = Query::new(resource);
        query.filter = Some(Filter::eq(pk, id.clone()));
        Ok(self.read(&query).await?.into_iter().next())
    }

    async fn update(
        &self,
        resource: &str,
        pk: &str,
        id: &Value,
        changes: &Record,
    ) -> Result<Record> {
        let table = self.table(resource)?;
        // SQL has no empty `SET`; with nothing to change, return the row as is.
        let row = if changes.iter().next().is_none() {
            self.get(resource, pk, id).await?
        } else {
            self.update_row(table, pk, id, changes, None).await?
        };
        row.ok_or_else(|| not_found(resource, id))
    }

    async fn update_versioned(
        &self,
        resource: &str,
        pk: &str,
        id: &Value,
        changes: &Record,
        version_attribute: &str,
        expected: &Value,
    ) -> Result<Record> {
        let table = self.table(resource)?;
        let expected = Some((version_attribute, expected));
        if let Some(row) = self.update_row(table, pk, id, changes, expected).await? {
            return Ok(row);
        }
        // Nothing matched: either the row is gone, or someone changed it first.
        match self.get(resource, pk, id).await? {
            Some(_) => Err(Error::Conflict {
                resource: resource.to_string(),
                message: "the row has changed since it was read".to_string(),
            }),
            None => Err(not_found(resource, id)),
        }
    }

    async fn destroy(&self, resource: &str, pk: &str, id: &Value) -> Result<()> {
        let table = self.table(resource)?;
        let (pk, kind) = table.column(pk)?;
        let mut binds = Binds::default();
        let sql = format!(
            "DELETE FROM {} WHERE {pk} = {}",
            table.name,
            binds.compare(kind, id)
        );
        // Deleting a row that is already gone is not an error.
        binds
            .query(&sql)
            .execute(&mut *self.conn().await?)
            .await
            .map_err(|e| write_error(table, true, e))?;
        Ok(())
    }
}

/// A [`PgLayer`] whose source is a transaction is the domain's unit of work.
#[async_trait]
impl Transaction for PgLayer {
    async fn commit(self: Box<Self>) -> Result<()> {
        match self.source {
            Source::Txn(txn) => txn.into_inner().commit().await.map_err(db),
            Source::Pool(_) => Err(Error::Unsupported("no open transaction".into())),
        }
    }

    async fn rollback(self: Box<Self>) -> Result<()> {
        match self.source {
            Source::Txn(txn) => txn.into_inner().rollback().await.map_err(db),
            Source::Pool(_) => Err(Error::Unsupported("no open transaction".into())),
        }
    }
}

// ── the store ────────────────────────────────────────────────────────────────

/// The backend of every request [`Context`]. Cheap to clone: it shares one pool.
#[derive(Clone)]
pub struct PgStore {
    pool: PgPool,
    layer: std::sync::Arc<PgLayer>,
}

impl PgStore {
    /// Connect to `url`, serving `tables`. With `search_path` set, every
    /// connection works in that schema.
    pub async fn connect(
        url: &str,
        tables: &'static [Table],
        search_path: Option<&str>,
    ) -> Result<Self> {
        let mut options = PgConnectOptions::from_str(url).map_err(db)?;
        if let Some(schema) = search_path {
            options = options.options([("search_path", schema)]);
        }
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect_with(options)
            .await
            .map_err(db)?;
        let layer = std::sync::Arc::new(PgLayer {
            source: Source::Pool(pool.clone()),
            tables,
        });
        Ok(Self { pool, layer })
    }

    /// Create the Petstore tables that don't exist yet.
    pub async fn migrate(&self) -> Result<()> {
        sqlx::raw_sql(include_str!("schema.sql"))
            .execute(&self.pool)
            .await
            .map_err(db)?;
        Ok(())
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

#[async_trait]
impl Store for PgStore {
    fn layer(&self) -> &dyn DataLayer {
        &*self.layer
    }

    /// The domain runs each write, and the outbox insert that goes with it, in
    /// one of these. Dropping it without committing rolls back.
    async fn begin(&self) -> Result<Option<Box<dyn Transaction>>> {
        let txn = self.pool.begin().await.map_err(db)?;
        Ok(Some(Box::new(PgLayer {
            source: Source::Txn(Mutex::new(txn)),
            tables: self.layer.tables,
        })))
    }
}

// ── typed queries: reads a Filter can't express ──────────────────────────────

/// `GET /store/inventory`: how many pets have each status.
pub struct Inventory;

#[async_trait]
impl TypedQuery<PgStore> for Inventory {
    type Resource = StatusCount;

    async fn run(&self, ctx: &Context<PgStore>) -> Result<Vec<Record>> {
        let rows = sqlx::query("SELECT status, count(*) AS count FROM pet GROUP BY status")
            .fetch_all(ctx.backend().pool())
            .await
            .map_err(db)?;
        rows.iter()
            .map(|row| {
                Ok(ash_domain::record! {
                    status: row.try_get::<String, _>("status").map_err(db)?,
                    count: row.try_get::<i64, _>("count").map_err(db)?,
                })
            })
            .collect()
    }
}

/// `GET /pet/findByTags`: pets carrying any of the tag names. Tags live inside
/// a JSON column, so this needs its own SQL. The domain still authorizes it,
/// and redacts its rows, as a read of [`Pet`].
pub struct PetsByTags(pub Vec<String>);

#[async_trait]
impl TypedQuery<PgStore> for PetsByTags {
    type Resource = Pet;

    async fn run(&self, ctx: &Context<PgStore>) -> Result<Vec<Record>> {
        let sql = format!(
            "SELECT {} FROM pet WHERE EXISTS (\
                 SELECT 1 FROM jsonb_array_elements(pet.tags) AS tag \
                 WHERE tag ->> 'name' = ANY($1)) \
             ORDER BY pet.id LIMIT 1000",
            PET.select_list()
        );
        let rows = sqlx::query(&sql)
            .bind(&self.0)
            .fetch_all(ctx.backend().pool())
            .await
            .map_err(db)?;
        rows.iter().map(|row| PET.decode(row)).collect()
    }
}
