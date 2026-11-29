//! The [Swagger Petstore](https://petstore3.swagger.io/) on ash-domain and
//! PostgreSQL, with a transactional outbox.
//!
//! ```sh
//! docker compose -f examples/petstore/compose.yaml up -d --wait
//! cargo run --example petstore
//! ```
//!
//! `README.md` next to this file has requests to try. The pieces:
//!
//! | file | what is in it |
//! |------|---------------|
//! | `domain.rs` | resources, validations, password hashing, policies |
//! | `db.rs` | a PostgreSQL `DataLayer` and transactional `Store` |
//! | `outbox.rs` | the `EventStager` that writes the `events` table |
//! | `api.rs` | the 19 HTTP operations |
//! | `schema.sql` | the tables |

mod api;
mod db;
mod domain;
mod outbox;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use ash_domain::{Error, Result};

/// Matches `compose.yaml`.
const DATABASE_URL: &str = "postgres://postgres:petstore@localhost:55432/petstore";

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

#[tokio::main]
async fn main() -> Result<()> {
    let url = env("DATABASE_URL", DATABASE_URL);
    let address = env("PETSTORE_ADDR", "127.0.0.1:8080");
    // The demo key the Swagger Petstore documents. Set your own.
    let api_key = env("PETSTORE_API_KEY", "special-key");

    let store = db::PgStore::connect(&url, db::TABLES, None).await?;
    store.migrate().await?;
    let app = api::App {
        domain: Arc::new(domain::build()),
        store,
        api_key: api_key.into(),
    };

    let listener = tokio::net::TcpListener::bind(&address)
        .await
        .map_err(|e| Error::data_layer(format!("cannot listen on {address}: {e}")))?;
    println!("petstore listening on http://{address}/api/v3");
    let pool = app.store.pool().clone();
    axum::serve(listener, api::router(app))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|e| Error::data_layer(format!("server failed: {e}")))?;
    pool.close().await;
    Ok(())
}
