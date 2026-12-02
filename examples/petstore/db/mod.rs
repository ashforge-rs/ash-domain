//! Storage: one SQL data layer, run on PostgreSQL or SQLite, chosen at startup.
//!
//! | file | what is in it |
//! |------|---------------|
//! | `sql.rs` | the tables, and filters, sorting and paging as SQL |
//! | `layer.rs` | the `DataLayer` and transactions, written once |
//! | `postgres.rs`, `sqlite.rs` | what differs between the databases |
//! | `postgres.sql`, `sqlite.sql` | the schemas |

mod layer;
mod postgres;
mod sql;
mod sqlite;

use std::str::FromStr;
use std::sync::Arc;

use ash_domain::value::Record;
use ash_domain::{Context, DataLayer, Error, Result, Store, Transaction, TypedQuery, async_trait};

use layer::Backend;
pub use sql::{TABLES, Table};
// For tests that read tables directly, or declare one of their own.
#[cfg(test)]
pub use sql::{Kind, to_json};

use crate::domain::{Pet, StatusCount};

/// Which database to use: `PETSTORE_STORE` or `--store`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreKind {
    Postgres,
    Sqlite,
}

impl StoreKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Sqlite => "sqlite",
        }
    }

    /// Where the store is when `DATABASE_URL` doesn't say.
    fn default_url(self) -> &'static str {
        match self {
            Self::Postgres => crate::DATABASE_URL,
            // A file in the working directory.
            Self::Sqlite => "sqlite:petstore.db",
        }
    }

    /// `url`, or the default, checked to be for this kind of database. SQLite
    /// would otherwise take a PostgreSQL URL for a file name.
    pub fn url(self, url: Option<&str>) -> Result<&str> {
        let url = url.unwrap_or(self.default_url());
        let fits = match self {
            Self::Postgres => url.starts_with("postgres:") || url.starts_with("postgresql:"),
            Self::Sqlite => url.starts_with("sqlite:"),
        };
        // The URL may hold a password, so it isn't repeated here.
        fits.then_some(url).ok_or_else(|| {
            Error::invalid(format!(
                "the {name} store needs a `{name}:` URL; check DATABASE_URL",
                name = self.name()
            ))
        })
    }
}

impl FromStr for StoreKind {
    type Err = String;

    fn from_str(name: &str) -> std::result::Result<Self, String> {
        [Self::Postgres, Self::Sqlite]
            .into_iter()
            .find(|kind| kind.name() == name)
            .ok_or_else(|| format!("`{name}` is not a store (expected postgres or sqlite)"))
    }
}

/// The backend of every request [`Context`]. Cheap to clone: it shares one pool.
#[derive(Clone)]
pub struct Db {
    kind: StoreKind,
    backend: Arc<dyn Backend>,
}

impl Db {
    /// Connect to the store at `url`, or at its default address.
    pub async fn connect(kind: StoreKind, url: Option<&str>) -> Result<Self> {
        let url = kind.url(url)?;
        match kind {
            StoreKind::Postgres => Self::postgres(url, TABLES, None).await,
            StoreKind::Sqlite => Self::sqlite(url, TABLES).await,
        }
    }

    /// PostgreSQL, serving `tables`. With `search_path` set, every connection
    /// works in that schema.
    pub async fn postgres(
        url: &str,
        tables: &'static [Table],
        search_path: Option<&str>,
    ) -> Result<Self> {
        Ok(Self {
            kind: StoreKind::Postgres,
            backend: Arc::new(postgres::connect(url, tables, search_path).await?),
        })
    }

    /// SQLite, serving `tables`. The database file is created if missing.
    pub async fn sqlite(url: &str, tables: &'static [Table]) -> Result<Self> {
        Ok(Self {
            kind: StoreKind::Sqlite,
            backend: Arc::new(sqlite::connect(url, tables).await?),
        })
    }

    pub fn kind(&self) -> StoreKind {
        self.kind
    }

    /// Create the Petstore tables that don't exist yet.
    pub async fn migrate(&self) -> Result<()> {
        self.backend.migrate().await
    }

    /// Run SQL of your own, for setting up tests.
    #[cfg(test)]
    pub async fn execute(&self, sql: &'static str) -> Result<()> {
        self.backend.execute(sql).await
    }

    pub async fn close(&self) {
        self.backend.close().await;
    }
}

#[async_trait]
impl Store for Db {
    fn layer(&self) -> &dyn DataLayer {
        self.backend.layer()
    }

    /// The domain runs each write, and the outbox insert that goes with it, in
    /// one of these. Dropping it without committing rolls back.
    async fn begin(&self) -> Result<Option<Box<dyn Transaction>>> {
        self.backend.begin().await.map(Some)
    }
}

// ── typed queries: reads a Filter can't express ──────────────────────────────

/// `GET /store/inventory`: how many pets have each status.
pub struct Inventory;

#[async_trait]
impl TypedQuery<Db> for Inventory {
    type Resource = StatusCount;

    async fn run(&self, ctx: &Context<Db>) -> Result<Vec<Record>> {
        ctx.backend().backend.count_by_status().await
    }
}

/// `GET /pet/findByTags`: pets carrying any of the tag names. Tags live inside
/// a JSON column, so this needs its own SQL. The domain still authorizes it,
/// and redacts its rows, as a read of [`Pet`].
pub struct PetsByTags(pub Vec<String>);

#[async_trait]
impl TypedQuery<Db> for PetsByTags {
    type Resource = Pet;

    async fn run(&self, ctx: &Context<Db>) -> Result<Vec<Record>> {
        ctx.backend().backend.pets_by_tags(&self.0).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_takes_only_its_own_urls() {
        assert_eq!(StoreKind::Sqlite.url(None).unwrap(), "sqlite:petstore.db");
        assert!(StoreKind::Postgres.url(Some("postgresql://h/db")).is_ok());
        for (kind, url) in [
            (StoreKind::Sqlite, "postgres://u:secret@h/db"),
            (StoreKind::Postgres, "sqlite:petstore.db"),
        ] {
            let message = kind.url(Some(url)).unwrap_err().to_string();
            assert!(message.contains("DATABASE_URL"), "{message}");
            assert!(!message.contains("secret"), "{message}");
        }
        assert!("mysql".parse::<StoreKind>().is_err());
    }
}
