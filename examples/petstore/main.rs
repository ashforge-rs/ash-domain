//! The [Swagger Petstore](https://petstore3.swagger.io/) on ash-domain and
//! PostgreSQL or SQLite, with a transactional outbox, served over HTTP or
//! driven from the command line.
//!
//! ```sh
//! docker compose -f examples/petstore/compose.yaml up -d --wait
//! cargo run --example petstore                       # the HTTP API
//! cargo run --example petstore -- store inventory    # one command
//! cargo run --example petstore -- --help
//! PETSTORE_STORE=sqlite cargo run --example petstore   # no database server
//! ```
//!
//! `README.md` next to this file has more to try. The pieces:
//!
//! | file | what is in it |
//! |------|---------------|
//! | `domain.rs` | resources, validations, password hashing, policies |
//! | `db/` | a SQL `DataLayer` and transactional `Store` for both databases |
//! | `outbox.rs` | the `EventStager` that writes the `events` table |
//! | `ops.rs` | the 19 operations, shared by both interfaces |
//! | `api.rs` | the HTTP interface |
//! | `cli.rs` | the command-line interface |
//! | `sandbox_tests.rs` | the domain under the sandbox (`--features sandbox`) |

mod api;
mod cli;
mod db;
mod domain;
mod ops;
mod outbox;
#[cfg(all(test, feature = "sandbox"))]
mod sandbox_tests;
#[cfg(test)]
mod tests;

use std::process::ExitCode;

use ash_domain::{Error, Result};
use clap::Parser;

use cli::{Cli, Command};

/// Matches `compose.yaml`.
const DATABASE_URL: &str = "postgres://postgres:petstore@localhost:55432/petstore";

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

#[tokio::main]
async fn main() -> ExitCode {
    // Usage errors exit here, with status 2.
    match start(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {}", with_causes(&e));
            ExitCode::FAILURE
        }
    }
}

/// The error and what caused it: "data layer error: postgres" alone doesn't say
/// whether the password was wrong or the server is down. Only the command line
/// prints causes; the HTTP API hides them from its callers.
fn with_causes(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        let text = next.to_string();
        // Some errors already include their cause in their own message.
        if !message.ends_with(&text) {
            message.push_str(&format!(": {text}"));
        }
        cause = next.source();
    }
    message
}

async fn start(cli: Cli) -> Result<()> {
    let store = db::Db::connect(cli.store, cli.database_url.as_deref()).await?;
    store.migrate().await?;
    // The demo key the Swagger Petstore documents. Set your own.
    let app = ops::App::new(store, &env("PETSTORE_API_KEY", "special-key"));
    let store = app.store.clone();

    let result = match cli.command {
        None => serve(app, None).await,
        Some(Command::Serve { address }) => serve(app, address).await,
        Some(Command::Run(operation)) => {
            let ctx = app.context(cli.api_key.as_deref());
            cli::run(&app, ctx, operation, &mut std::io::stdin())
                .await
                .map(|output| println!("{output}"))
        }
    };
    store.close().await;
    result
}

async fn serve(app: ops::App, address: Option<String>) -> Result<()> {
    let address = address.unwrap_or_else(|| env("PETSTORE_ADDR", "127.0.0.1:8080"));
    let listener = tokio::net::TcpListener::bind(&address)
        .await
        .map_err(|e| Error::data_layer(format!("cannot listen on {address}: {e}")))?;
    let store = app.store.kind().name();
    println!("petstore ({store}) listening on http://{address}/api/v3");
    axum::serve(listener, api::router(app))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|e| Error::data_layer(format!("server failed: {e}")))
}
