//! What PostgreSQL does its own way.

use std::str::FromStr;

use ash_domain::value::Record;
use ash_domain::{Error, Result, async_trait};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgPool, Postgres};
use tokio::sync::Mutex;

use super::layer::{Driver, SqlLayer};
use super::sql::{Kind, Param, Table, bind_all, db, decode, refusal};

pub enum PgDriver {
    Pool(PgPool),
    /// Behind a lock because a statement needs the connection exclusively.
    Txn(Mutex<sqlx::Transaction<'static, Postgres>>),
}

pub async fn connect(
    url: &str,
    tables: &'static [Table],
    search_path: Option<&str>,
) -> Result<SqlLayer<PgDriver>> {
    let mut options = PgConnectOptions::from_str(url).map_err(db)?;
    if let Some(schema) = search_path {
        options = options.options([("search_path", schema)]);
    }
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect_with(options)
        .await
        .map_err(db)?;
    Ok(SqlLayer {
        driver: PgDriver::Pool(pool),
        tables,
    })
}

fn no_transaction() -> Error {
    Error::Unsupported("no open transaction".into())
}

#[async_trait]
impl Driver for PgDriver {
    const SCHEMA: &'static str = include_str!("postgres.sql");
    const NO_LIMIT: &'static str = "ALL";

    fn placeholder(kind: Kind, n: usize) -> String {
        match kind {
            Kind::Json => format!("${n}::text::jsonb"),
            Kind::Timestamp => format!("${n}::text::timestamptz"),
            Kind::Millis => format!("to_timestamp(${n}::bigint / 1000.0)"),
            _ => format!("${n}"),
        }
    }

    fn select_expr(kind: Kind, name: &str) -> String {
        match kind {
            Kind::Json => format!("{name}::text AS {name}"),
            // The form the domain writes.
            Kind::Timestamp => format!(
                "to_char({name} AT TIME ZONE 'UTC', \
                 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS {name}"
            ),
            Kind::Millis => format!("(extract(epoch FROM {name}) * 1000)::bigint AS {name}"),
            _ => name.to_string(),
        }
    }

    fn tags() -> (&'static str, &'static str) {
        ("jsonb_array_elements(pet.tags) AS tag", "tag ->> 'name'")
    }

    fn is_malformed(code: &str) -> bool {
        // Class 22 is "data exception", such as a NUL byte in text.
        code.starts_with("22")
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
            Self::Pool(pool) => Ok(Self::Txn(Mutex::new(pool.begin().await.map_err(db)?))),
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
