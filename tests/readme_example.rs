//! The README's quick-start example, compiled.
//!
//! The README is the crate's front door and is not doctested (it is rendered by
//! crates.io and GitHub, not by rustdoc), so its one code block lives here too —
//! if the API moves, this fails to build rather than the README quietly going
//! stale. Keep the two in step.
#![cfg(feature = "derive")]

use std::sync::Arc;

use ash_domain::action::Changeset;
use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{Context, Domain, Error, Resource, Result, Value, filter, record};

#[derive(Resource, Default, Debug)]
#[action(create, name = "create", validate = has_title)]
struct Todo {
    #[attribute(primary_key)]
    id: String,
    title: String,
    #[attribute(default = false)]
    done: bool,
}

#[ash_domain::validation]
async fn has_title(cs: &Changeset) -> Result<()> {
    match cs.attribute("title").and_then(Value::as_str) {
        Some(t) if !t.trim().is_empty() => Ok(()),
        _ => Err(Error::invalid_field("title", "a todo needs a title")),
    }
}

async fn run() -> Result<()> {
    // Authorization is default-deny; `permissive()` opts out for this example.
    let domain = Domain::builder().register::<Todo>().permissive().build();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));

    domain
        .create::<Todo>(&mut ctx, record! { title: "buy milk" })
        .await?;
    let open: Vec<Todo> = domain
        .read::<Todo>(&ctx)
        .filter(filter!(Todo: !done))
        .await?;

    println!("{} open todo(s)", open.len());
    Ok(())
}

#[tokio::test]
async fn the_readme_example_runs() {
    run().await.expect("the front-door example works");
}
