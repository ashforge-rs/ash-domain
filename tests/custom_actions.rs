//! End-to-end coverage for **custom actions declared on the `Resource` derive**.
//!
//! A `#[action(update, name = "completed")]` attribute makes the derive emit an
//! `ActionDef` named `completed`, run with
//! `domain.run::<Note>(&mut ctx, "completed", ActionInput::update(id, params))`.
//! A custom read action is reached through the read builder's
//! [`action`](ash_domain::ReadRequest::action). Behavior (what the action
//! changes) is supplied by the caller's params here; the derive only *declares*
//! the action.
//!
//! These live in an external test crate on purpose: the derive expands to
//! `::ash_domain::…` paths that only resolve outside `ash-domain` itself.
#![cfg(feature = "derive")]

use std::sync::Arc;

use ash_domain::Store;
use ash_domain::action::ActionInput;
use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{Context, Domain, Record, Resource, Value};

#[derive(Resource, Default)]
#[resource(name = "note")]
// A custom update-shaped action beyond the default CRUD set.
#[action(update, name = "completed")]
// A custom read-shaped action, to exercise the read signature too.
#[action(read, name = "recent")]
struct Note {
    #[attribute(primary_key)]
    id: String,
    title: String,
    #[attribute(default = false)]
    done: bool,
}

fn note_domain() -> Domain {
    Domain::builder().register::<Note>().permissive().build()
}

async fn seed(domain: &Domain, ctx: &mut Context<impl Store>) -> Value {
    let created = domain
        .create::<Note>(ctx, Record::from_iter([("title", "buy milk")]))
        .await
        .unwrap();
    Value::from(created.id)
}

#[tokio::test]
async fn run_drives_a_custom_action_by_name() {
    let domain = note_domain();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
    let id = seed(&domain, &mut ctx).await;

    let outcome = domain
        .run::<Note>(
            &mut ctx,
            "completed",
            ActionInput::update(id, Record::from_iter([("done", true)])),
        )
        .await
        .unwrap();

    let row = outcome.into_data::<Note>().unwrap();
    assert!(row.done);
    assert_eq!(row.title, "buy milk"); // untouched fields survive the merge
}

#[tokio::test]
async fn custom_read_action_is_declared_and_callable() {
    let domain = note_domain();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
    seed(&domain, &mut ctx).await;

    // The `recent` custom read action returns rows, via the read builder…
    let rows: Vec<Note> = domain.read::<Note>(&ctx).action("recent").await.unwrap();
    assert_eq!(rows.len(), 1);

    // …and via run by name.
    let outcome = domain
        .run::<Note>(
            &mut ctx,
            "recent",
            ActionInput::read(ash_domain::Query::new("note")),
        )
        .await
        .unwrap();
    assert_eq!(outcome.into_records().unwrap().len(), 1);
}

#[tokio::test]
async fn unknown_action_name_is_rejected() {
    let domain = note_domain();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
    let id = seed(&domain, &mut ctx).await;

    // An action the resource never declared is an error, not a silent no-op.
    let err = domain
        .run::<Note>(&mut ctx, "nope", ActionInput::update(id, Record::new()))
        .await;
    assert!(err.is_err());
}
