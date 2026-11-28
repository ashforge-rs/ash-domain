//! A todo app backed by real SQLite: create, read, update, delete, with
//! optimistic concurrency.
//!
//! Run with:
//!
//! ```sh
//! cargo run --example todo_sqlite
//! ```
//!
//! Two pieces:
//!
//! 1. A [`Todo`] resource, declared with the derive. Its `version` attribute
//!    makes updates conditional: a stale update fails instead of silently
//!    overwriting someone else's change.
//! 2. A `SqliteDataLayer` implementing the whole [`DataLayer`] contract over
//!    `sqlx`: filters, sorting, cursor and offset paging, row bounds,
//!    all-or-nothing batches and conditional writes. Values are always bound as
//!    parameters, and table and column names come only from the layer's own
//!    table list, so caller input never reaches the SQL text.
//!
//! The tests at the bottom run the crate's conformance kit against the layer,
//! which is how to check a layer of your own:
//!
//! ```sh
//! cargo test --example todo_sqlite
//! ```
//!
//! With the `sandbox` feature, the same domain also runs under the **sandbox**,
//! with the SQLite layer wrapped in a recording, fault-injectable `SpyLayer`;
//! see `sandbox_demo`.
//!
//! ```sh
//! cargo run --example todo_sqlite --features sandbox
//! # add `trace` to also collect the pipeline's execution trace into the log
//! cargo run --example todo_sqlite --features sandbox,trace
//! ```

use std::sync::Arc;

use ash_domain::query::SortDirection;
use ash_domain::value::{Record, Value};
use ash_domain::{
    Context, DataLayer, Domain, Error, Filter, Query, Resource, Result, ValueEnum, async_trait,
    field, filter, record,
};
use sqlx::sqlite::{SqlitePoolOptions, SqliteRow};
use sqlx::{Row, Sqlite, SqlitePool};

// ── the resource ─────────────────────────────────────────────────────────────

/// A closed set of todo states. `#[derive(ValueEnum)]` stores them as strings
/// (`"open"`, `"done"`, `"in_progress"`): typed in Rust, plain TEXT in SQLite.
#[derive(ValueEnum, Clone, Copy, PartialEq, Debug, Default)]
enum Status {
    #[default]
    Open,
    Done,
    #[value(rename = "in_progress")]
    InProgress,
}

#[derive(Resource, Default, Debug)]
#[resource(name = "todo")]
struct Todo {
    #[attribute(primary_key)]
    id: String,
    owner: String,
    message: String,
    #[attribute(enumerate)]
    status: Status,
    /// Every update must send the version it read; the domain sets the next one.
    #[attribute(version, default = 0)]
    version: i64,
}

// ── the storage: a DataLayer over SQLite ─────────────────────────────────────

/// What a column holds.
#[derive(Clone, Copy)]
enum Kind {
    Text,
    Int,
}

/// A table the layer serves: its schema, and the columns it may name in SQL.
struct Table {
    name: &'static str,
    columns: &'static [(&'static str, Kind)],
    ddl: &'static str,
}

impl Table {
    /// The column called `name`. Every column name that reaches the SQL text
    /// comes from here: the domain only passes declared attributes, but a layer
    /// should still never splice in a name it has not checked itself.
    fn column(&self, name: &str) -> Result<(&'static str, Kind)> {
        self.columns
            .iter()
            .copied()
            .find(|(column, _)| *column == name)
            .ok_or_else(|| Error::Unsupported(format!("`{}` has no column `{name}`", self.name)))
    }

    fn select(&self) -> String {
        let columns: Vec<_> = self.columns.iter().map(|(name, _)| *name).collect();
        columns.join(", ")
    }

    fn decode(&self, row: &SqliteRow) -> Result<Record> {
        let mut record = Record::new();
        for &(name, kind) in self.columns {
            let value = match kind {
                Kind::Text => Value::from(row.try_get::<String, _>(name).map_err(db)?),
                Kind::Int => Value::Int(row.try_get::<i64, _>(name).map_err(db)?),
            };
            record.insert(name, value);
        }
        Ok(record)
    }
}

const TODOS: Table = Table {
    name: "todo",
    columns: &[
        ("id", Kind::Text),
        ("owner", Kind::Text),
        ("message", Kind::Text),
        ("status", Kind::Text),
        ("version", Kind::Int),
    ],
    // Every column is NOT NULL, which keeps sorting and cursor paging simple.
    ddl: "CREATE TABLE todo (\
            id TEXT PRIMARY KEY, \
            owner TEXT NOT NULL, \
            message TEXT NOT NULL, \
            status TEXT NOT NULL, \
            version INTEGER NOT NULL)",
};

fn db(e: sqlx::Error) -> Error {
    Error::data_layer(e.to_string())
}

/// Values to bind, in the order their `?` placeholders appear in the SQL.
#[derive(Default)]
struct Binds(Vec<Value>);

impl Binds {
    /// A placeholder for `value` compared with (or stored in) a `kind` column.
    ///
    /// A null, or a value of another type, is written as a literal `NULL`: SQL
    /// then treats the comparison as *unknown*, which is exactly what
    /// [`Filter`] specifies.
    fn push(&mut self, kind: Kind, value: &Value) -> &'static str {
        match (kind, value) {
            (Kind::Text, Value::Str(_)) | (Kind::Int, Value::Int(_)) => {
                self.0.push(value.clone());
                "?"
            }
            _ => "NULL",
        }
    }

    fn query<'q>(
        self,
        sql: &'q str,
    ) -> sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments<'q>> {
        self.0
            .into_iter()
            .fold(sqlx::query(sql), |q, value| match value {
                Value::Int(i) => q.bind(i),
                Value::Str(s) => q.bind(s),
                other => unreachable!("push only keeps text and integers: {other:?}"),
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
            format!("{column} {} {}", op.as_sql(), binds.push(kind, value))
        }
        Filter::In { values, .. } if values.is_empty() => "0".into(),
        Filter::In { attribute, values } => {
            let (column, kind) = table.column(attribute)?;
            let marks: Vec<_> = values.iter().map(|v| binds.push(kind, v)).collect();
            format!("{column} IN ({})", marks.join(", "))
        }
        Filter::IsNull { attribute } => format!("{} IS NULL", table.column(attribute)?.0),
        Filter::And(fs) if fs.is_empty() => "1".into(),
        Filter::And(fs) => join(fs, " AND ", binds)?,
        Filter::Or(fs) if fs.is_empty() => "0".into(),
        Filter::Or(fs) => join(fs, " OR ", binds)?,
        Filter::Not(f) => format!("NOT ({})", condition(table, f, binds)?),
        // The domain resolves relationship filters before a layer runs.
        Filter::Related { .. } => {
            return Err(Error::Unsupported("unresolved relationship filter".into()));
        }
    })
}

/// The keyset condition for "rows after the cursor": past it on the first sort
/// key, or tied there and past it on the second, and so on.
fn after_cursor(table: &Table, query: &Query, binds: &mut Binds) -> Result<Option<String>> {
    let Some(cursor) = &query.after else {
        return Ok(None);
    };
    let keys = query.sort.iter().zip(cursor.keys()).collect::<Vec<_>>();
    let mut branches = Vec::new();
    for (i, (key, value)) in keys.iter().enumerate() {
        let mut terms = Vec::new();
        for (tied, tied_value) in &keys[..i] {
            let (column, kind) = table.column(&tied.attribute)?;
            terms.push(format!("{column} = {}", binds.push(kind, tied_value)));
        }
        let (column, kind) = table.column(&key.attribute)?;
        let past = match key.direction {
            SortDirection::Ascending => ">",
            SortDirection::Descending => "<",
        };
        terms.push(format!("{column} {past} {}", binds.push(kind, value)));
        branches.push(format!("({})", terms.join(" AND ")));
    }
    Ok(Some(branches.join(" OR ")))
}

/// Build the whole `SELECT` for a query: filter, cursor, order, offset, limit.
fn select(table: &Table, query: &Query) -> Result<(String, Binds)> {
    let mut binds = Binds::default();
    let mut sql = format!("SELECT {} FROM {}", table.select(), table.name);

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
                let direction = match key.direction {
                    SortDirection::Ascending => "ASC",
                    SortDirection::Descending => "DESC",
                };
                Ok(format!("{} {direction}", table.column(&key.attribute)?.0))
            })
            .collect::<Result<Vec<_>>>()?;
        sql.push_str(&format!(" ORDER BY {}", keys.join(", ")));
    }

    // Integers, so formatting them into the SQL is safe. SQLite needs a LIMIT
    // before an OFFSET; -1 means "no limit".
    match (query.limit, query.offset) {
        (Some(limit), offset) => {
            sql.push_str(&format!(" LIMIT {limit} OFFSET {}", offset.unwrap_or(0)));
        }
        (None, Some(offset)) => sql.push_str(&format!(" LIMIT -1 OFFSET {offset}")),
        (None, None) => {}
    }
    Ok((sql, binds))
}

/// Build an `INSERT` of the columns `record` carries.
fn insert(table: &Table, record: &Record) -> Result<(String, Binds)> {
    let mut binds = Binds::default();
    let mut columns = Vec::new();
    let mut marks = Vec::new();
    for (name, value) in record.iter() {
        let (column, kind) = table.column(name)?;
        columns.push(column);
        marks.push(binds.push(kind, value));
    }
    let sql = format!(
        "INSERT INTO {} ({}) VALUES ({})",
        table.name,
        columns.join(", "),
        marks.join(", ")
    );
    Ok((sql, binds))
}

fn insert_error(e: sqlx::Error) -> Error {
    match e.as_database_error() {
        Some(d) if d.is_unique_violation() => Error::invalid("a row with this key already exists"),
        _ => db(e),
    }
}

/// A [`DataLayer`] over SQLite, serving the tables it was opened with.
struct SqliteDataLayer {
    pool: SqlitePool,
    tables: &'static [Table],
}

impl SqliteDataLayer {
    /// Open an in-memory database and create `tables`.
    async fn connect(tables: &'static [Table]) -> Result<Self> {
        // One connection: an in-memory database lives as long as it does.
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .map_err(db)?;
        for table in tables {
            sqlx::query(table.ddl).execute(&pool).await.map_err(db)?;
        }
        Ok(Self { pool, tables })
    }

    fn table(&self, resource: &str) -> Result<&'static Table> {
        self.tables
            .iter()
            .find(|t| t.name == resource)
            .ok_or_else(|| Error::Unsupported(format!("no table for resource `{resource}`")))
    }

    /// `UPDATE … RETURNING` the row, if `id` exists and (when given) still holds
    /// the expected version. One statement, so the check and the write are
    /// atomic.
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
            sets.push(format!("{column} = {}", binds.push(kind, value)));
        }
        let (pk, kind) = table.column(pk)?;
        let mut filter = format!("{pk} = {}", binds.push(kind, id));
        if let Some((attribute, value)) = expected {
            let (column, kind) = table.column(attribute)?;
            filter.push_str(&format!(" AND {column} = {}", binds.push(kind, value)));
        }
        let sql = format!(
            "UPDATE {} SET {} WHERE {filter} RETURNING {}",
            table.name,
            sets.join(", "),
            table.select()
        );
        let row = binds
            .query(&sql)
            .fetch_optional(&self.pool)
            .await
            .map_err(db)?;
        row.map(|row| table.decode(&row)).transpose()
    }
}

#[async_trait]
impl DataLayer for SqliteDataLayer {
    async fn create(&self, resource: &str, _pk: &str, record: Record) -> Result<Record> {
        let (sql, binds) = insert(self.table(resource)?, &record)?;
        binds
            .query(&sql)
            .execute(&self.pool)
            .await
            .map_err(insert_error)?;
        Ok(record)
    }

    /// The default `create_many` inserts row by row; a transaction makes the
    /// batch all-or-nothing.
    async fn create_many(
        &self,
        resource: &str,
        _pk: &str,
        records: Vec<Record>,
    ) -> Result<Vec<Record>> {
        let table = self.table(resource)?;
        let mut txn = self.pool.begin().await.map_err(db)?;
        for record in &records {
            let (sql, binds) = insert(table, record)?;
            // Dropping `txn` on an error rolls the earlier rows back.
            binds
                .query(&sql)
                .execute(&mut *txn)
                .await
                .map_err(insert_error)?;
        }
        txn.commit().await.map_err(db)?;
        Ok(records)
    }

    async fn read(&self, query: &Query) -> Result<Vec<Record>> {
        let table = self.table(&query.resource)?;
        let (sql, binds) = select(table, query)?;
        let rows = binds.query(&sql).fetch_all(&self.pool).await.map_err(db)?;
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
        row.ok_or_else(|| Error::NotFound(format!("{resource}/{id:?}")))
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
                message: format!("{id:?} has changed since it was read"),
            }),
            None => Err(Error::NotFound(format!("{resource}/{id:?}"))),
        }
    }

    async fn destroy(&self, resource: &str, pk: &str, id: &Value) -> Result<()> {
        let table = self.table(resource)?;
        let (pk, kind) = table.column(pk)?;
        let mut binds = Binds::default();
        let sql = format!(
            "DELETE FROM {} WHERE {pk} = {}",
            table.name,
            binds.push(kind, id)
        );
        // Deleting a row that is already gone is not an error.
        binds.query(&sql).execute(&self.pool).await.map_err(db)?;
        Ok(())
    }
}

// ── the sandbox, over the real layer ─────────────────────────────────────────

/// The same domain, driven under the sandbox, against the *real* SQLite layer.
///
/// The bundled `sb.context()` would hand out an in-memory store; this scenario
/// wants the actual `SqliteDataLayer`, so the layer goes inside a
/// [`SpyLayer`](ash_domain::sandbox::SpyLayer) sharing the sandbox's effect log
/// and fault plan. Every call is then recorded (values and outcome) and can be
/// failed on purpose, while `sb.builder()` keeps time and ids deterministic.
#[cfg(feature = "sandbox")]
async fn sandbox_demo() -> Result<()> {
    use ash_domain::sandbox::{Sandbox, SpyLayer};
    use ash_domain::{expect_count, expect_one};

    let sb = Sandbox::new();
    // With `--features sandbox,trace`, also collect the execution trace: the
    // pipeline's spans and events join the same effect log.
    #[cfg(feature = "trace")]
    let _trace_guard = sb.collect_tracing();
    let layer = Arc::new(
        SpyLayer::new(
            SqliteDataLayer::connect(&[TODOS]).await?,
            sb.effects.clone(),
        )
        .with_faults(sb.faults.clone()),
    );
    let domain = sb.builder().register::<Todo>().build();
    #[cfg(feature = "trace")]
    domain.enable_tracing();
    let mut ctx = Context::new(layer);

    // A committed create: recorded as a "write" (outcome "ok") and, after the
    // commit, as an "event". The id comes from the seeded generator.
    let todo = record! { owner: "alice", message: "water plants", status: Status::Open };
    let created = domain.create::<Todo>(&mut ctx, todo.clone()).await?;
    println!("sandbox    created {} (deterministic id)", created.id);

    // Script a fault: the db "goes down" for writes. The call is still recorded
    // (outcome "fault") but never reaches SQLite.
    sb.faults
        .set(|call| (call.kind == "write").then(|| Error::data_layer("injected: db down")));
    let err = domain.create::<Todo>(&mut ctx, todo).await.unwrap_err();
    sb.faults.clear();
    println!("sandbox    second create failed on purpose: {err}");

    // One committed write, one faulted write, and exactly one event, because
    // the faulted create never committed.
    expect_one!(sb.effects, "write", op: "create", outcome: "ok")?;
    expect_one!(sb.effects, "write", op: "create", outcome: "fault")?;
    expect_count!(sb.effects, 1, "event")?;

    // The trace tells the same story: both creates were staged and authorized,
    // but only one reached "persisted".
    #[cfg(feature = "trace")]
    {
        expect_count!(sb.effects, 2, "trace", step: "staged")?;
        expect_count!(sb.effects, 1, "trace", step: "persisted")?;
    }

    // The real layer agrees with the log.
    let rows = domain.read::<Todo>(&ctx).await?;
    println!(
        "sandbox    sqlite holds {} row(s), as the log said",
        rows.len()
    );
    Ok(())
}

// ── the app ──────────────────────────────────────────────────────────────────

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    // A data layer in an `Arc` is already a `Store`, so it is the backend.
    // `permissive()` keeps this example about storage, not authorization.
    let layer = SqliteDataLayer::connect(&[TODOS]).await?;
    let domain = Domain::builder().register::<Todo>().permissive().build();
    let mut ctx = Context::new(Arc::new(layer));

    // ── create ───────────────────────────────────────────────────────────────
    let todo = domain
        .create::<Todo>(
            &mut ctx,
            record! { owner: "alice", message: "buy milk", status: Status::Open },
        )
        .await?;
    println!("created    {:?} (version {})", todo.message, todo.version);

    // A batch is all-or-nothing.
    domain
        .create_many::<Todo>(
            &mut ctx,
            [
                record! { owner: "alice", message: "water plants", status: Status::Open },
                record! { owner: "bo", message: "file taxes", status: Status::Done },
            ],
        )
        .await?;

    // ── update, and a lost race ──────────────────────────────────────────────
    // An update sends the version it read.
    let started = domain
        .update::<Todo>(
            &mut ctx,
            todo.id.clone(),
            record! { status: Status::InProgress, version: todo.version },
        )
        .await?;
    println!(
        "updated    {:?} (version {})",
        started.status, started.version
    );

    // Someone still holding the old version is refused, not silently applied.
    let stale = domain
        .update::<Todo>(
            &mut ctx,
            todo.id.clone(),
            record! { message: "buy oat milk", version: todo.version },
        )
        .await;
    match stale {
        Err(Error::Conflict { .. }) => println!("stale      update refused: reload and retry"),
        other => {
            return Err(Error::invalid(format!(
                "expected a conflict, got {other:?}"
            )));
        }
    }

    // ── read: filter, sort, page ─────────────────────────────────────────────
    // Sort by `id` last: a cursor needs an order with no ties.
    let mut pending = domain
        .read::<Todo>(&ctx)
        .filter(filter!(Todo: owner == "alice" && status != Status::Done))
        .sort_asc(field!(Todo: message))
        .sort_asc(field!(Todo: id))
        .limit(1)
        .page()
        .await?;
    loop {
        for todo in pending.rows() {
            println!("pending    {:?}", todo.message);
        }
        let Some(cursor) = pending.cursor().cloned() else {
            break;
        };
        pending = domain
            .read::<Todo>(&ctx)
            .filter(filter!(Todo: owner == "alice" && status != Status::Done))
            .sort_asc(field!(Todo: message))
            .sort_asc(field!(Todo: id))
            .limit(1)
            .after(cursor)
            .page()
            .await?;
    }

    // ── destroy ──────────────────────────────────────────────────────────────
    domain.destroy::<Todo>(&mut ctx, todo.id.clone()).await?;
    let gone = domain.read::<Todo>(&ctx).get(todo.id).await?.is_none();
    println!("destroyed  gone: {gone}");

    #[cfg(feature = "sandbox")]
    sandbox_demo().await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use ash_domain::datalayer::conformance::Conformance;

    use super::*;

    /// The conformance kit's scratch table: a string key, one string column, and
    /// the version column its conditional-write check writes.
    const SCRATCH: Table = Table {
        name: "scratch",
        columns: &[
            ("id", Kind::Text),
            ("label", Kind::Text),
            ("__ash_conf_version", Kind::Int),
        ],
        ddl: "CREATE TABLE scratch (\
                id TEXT PRIMARY KEY, \
                label TEXT NOT NULL, \
                __ash_conf_version INTEGER NOT NULL DEFAULT 0)",
    };

    #[tokio::test]
    async fn the_layer_passes_the_conformance_kit() {
        let layer = SqliteDataLayer::connect(&[SCRATCH]).await.unwrap();
        let report = Conformance::new("scratch", "id").check(&layer).await;
        assert!(report.is_conformant(), "{report}");
        // Conditional writes are implemented, not declined.
        assert!(report.passed().contains(&"honours-conditional-write"));
    }

    async fn todos() -> (Domain, Context<Arc<SqliteDataLayer>>) {
        let layer = SqliteDataLayer::connect(&[TODOS]).await.unwrap();
        let domain = Domain::builder().register::<Todo>().permissive().build();
        (domain, Context::new(Arc::new(layer)))
    }

    fn todo(id: &str, message: &str) -> Record {
        record! { id: id, owner: "alice", message: message, status: Status::Open }
    }

    #[tokio::test]
    async fn a_stale_update_is_a_conflict_and_changes_nothing() {
        let (domain, mut ctx) = todos().await;
        let created = domain
            .create::<Todo>(&mut ctx, todo("t1", "first"))
            .await
            .unwrap();
        let v = created.version;
        domain
            .update::<Todo>(&mut ctx, "t1", record! { message: "second", version: v })
            .await
            .unwrap();
        let stale = domain
            .update::<Todo>(&mut ctx, "t1", record! { message: "third", version: v })
            .await;
        assert!(matches!(stale, Err(Error::Conflict { .. })), "{stale:?}");
        let row = domain.read::<Todo>(&ctx).get("t1").await.unwrap().unwrap();
        assert_eq!(row.message, "second");
    }

    #[tokio::test]
    async fn a_batch_with_a_duplicate_key_writes_nothing() {
        let (domain, mut ctx) = todos().await;
        let result = domain
            .create_many::<Todo>(&mut ctx, [todo("t1", "a"), todo("t1", "b")])
            .await;
        assert!(matches!(result, Err(Error::Invalid { .. })), "{result:?}");
        assert!(domain.read::<Todo>(&ctx).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cursor_paging_walks_ties_in_both_directions() {
        let (domain, mut ctx) = todos().await;
        let rows = [
            todo("t1", "b"),
            todo("t2", "a"),
            todo("t3", "b"),
            todo("t4", "c"),
        ];
        domain.create_many::<Todo>(&mut ctx, rows).await.unwrap();

        let mut seen = Vec::new();
        let mut cursor = None;
        loop {
            let mut read = domain
                .read::<Todo>(&ctx)
                .sort_desc("message")
                .sort_asc("id")
                .limit(1);
            if let Some(cursor) = cursor {
                read = read.after(cursor);
            }
            let page = read.page().await.unwrap();
            seen.extend(page.rows().iter().map(|t| t.id.clone()));
            cursor = page.cursor().cloned();
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(seen, ["t4", "t1", "t3", "t2"]);
    }

    #[tokio::test]
    async fn hostile_input_is_data_not_sql() {
        let (domain, mut ctx) = todos().await;
        let hostile = "x'); DROP TABLE todo; --";
        domain
            .create::<Todo>(&mut ctx, todo("t1", hostile))
            .await
            .unwrap();
        let found = domain
            .read::<Todo>(&ctx)
            .filter(Filter::eq("message", hostile))
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        // A column the resource doesn't declare is refused before any SQL.
        let bad = domain
            .read::<Todo>(&ctx)
            .filter(Filter::eq(hostile, "y"))
            .await;
        assert!(matches!(bad, Err(Error::Invalid { .. })), "{bad:?}");
    }
}
