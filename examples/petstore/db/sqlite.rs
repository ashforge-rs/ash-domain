//! What SQLite does its own way.

use std::str::FromStr;
use std::time::Duration;

use ash_domain::value::Record;
use ash_domain::{Error, Result, async_trait};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use sqlx::{Sqlite, SqlitePool};
use tokio::sync::Mutex;

use super::layer::{Driver, SqlLayer};
use super::sql::{Kind, Param, Table, bind_all, db, decode, refusal};

pub enum SqliteDriver {
    Pool(SqlitePool),
    /// Behind a lock because a statement needs the connection exclusively.
    Txn(Mutex<sqlx::Transaction<'static, Sqlite>>),
}

pub async fn connect(url: &str, tables: &'static [Table]) -> Result<SqlLayer<SqliteDriver>> {
    let options = SqliteConnectOptions::from_str(url)
        .map_err(db)?
        .create_if_missing(true)
        // Readers carry on while one writer writes; a second writer waits.
        .journal_mode(SqliteJournalMode::Wal)
        .busy_timeout(Duration::from_secs(5))
        // Off by default in SQLite itself.
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(options)
        .await
        .map_err(db)?;
    Ok(SqlLayer {
        driver: SqliteDriver::Pool(pool),
        tables,
    })
}

fn no_transaction() -> Error {
    Error::Unsupported("no open transaction".into())
}

#[async_trait]
impl Driver for SqliteDriver {
    const SCHEMA: &'static str = include_str!("sqlite.sql");
    const NO_LIMIT: &'static str = "-1";

    // Values are stored as they are bound, so nothing needs converting.
    fn placeholder(_kind: Kind, n: usize) -> String {
        format!("?{n}")
    }

    fn select_expr(_kind: Kind, name: &str) -> String {
        name.to_string()
    }

    fn tags() -> (&'static str, &'static str) {
        (
            "json_each(pet.tags) AS tag",
            "json_extract(tag.value, '$.name')",
        )
    }

    async fn fetch(
        &self,
        table: &Table,
        sql: &str,
        params: Vec<Param>,
        deleting: bool,
    ) -> Result<Vec<Record>> {
        let query = bind_all!(sql, params);
        let rows = match self {
            Self::Pool(pool) => query.fetch_all(pool).await,
            Self::Txn(txn) => query.fetch_all(&mut **txn.lock().await).await,
        }
        .map_err(|e| refusal::<Self>(table, deleting, e))?;
        rows.iter().map(|row| decode(table, row)).collect()
    }

    async fn execute_script(&self, sql: &'static str) -> Result<()> {
        // Only ever needed outside a transaction: to create tables.
        let Self::Pool(pool) = self else {
            return Err(Error::Unsupported("scripts run on the pool".into()));
        };
        sqlx::raw_sql(sql).execute(pool).await.map_err(db)?;
        Ok(())
    }

    async fn begin(&self) -> Result<Self> {
        match self {
            // `IMMEDIATE` takes the write lock now, waiting for it if need be,
            // rather than failing at the first write.
            Self::Pool(pool) => Ok(Self::Txn(Mutex::new(
                pool.begin_with("BEGIN IMMEDIATE").await.map_err(db)?,
            ))),
            Self::Txn(_) => Err(Error::Unsupported("transactions don't nest".into())),
        }
    }

    async fn commit(self) -> Result<()> {
        match self {
            Self::Txn(txn) => txn.into_inner().commit().await.map_err(db),
            Self::Pool(_) => Err(no_transaction()),
        }
    }

    async fn rollback(self) -> Result<()> {
        match self {
            Self::Txn(txn) => txn.into_inner().rollback().await.map_err(db),
            Self::Pool(_) => Err(no_transaction()),
        }
    }

    async fn close(&self) {
        if let Self::Pool(pool) = self {
            pool.close().await;
        }
    }
}
