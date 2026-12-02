//! QUICKSTART.md, compiled.
//!
//! Every code block in the quickstart is lifted from this file, so if the API
//! moves, this fails to build rather than the guide quietly going stale. Keep
//! the two in step.
#![cfg(feature = "derive")]

use std::sync::Arc;

use ash_domain::action::Changeset;
use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{
    ActionInput, ActionKind, Admit, Context, Decision, Deny, Domain, Error, PolicyCheck,
    PolicyRequest, PolicySet, Resource, Result, ScopedPolicy, Value, field, filter, record,
};

// ── 1. Declare a resource ────────────────────────────────────────────────────

#[derive(Resource, Default, Debug)]
#[resource(name = "todo")]
#[action(create, name = "create", validate = has_title)]
#[action(update, name = "complete", change = mark_done)]
struct Todo {
    #[attribute(primary_key)]
    id: String,
    title: String,
    owner: String,
    #[attribute(default = false)]
    done: bool,
    #[attribute(default = 0)]
    priority: i64,
}

// ── 4. Behaviour: a validation and a change, as plain functions ──────────────

#[ash_domain::validation]
async fn has_title(cs: &Changeset) -> Result<()> {
    match cs.attribute("title").and_then(Value::as_str) {
        Some(t) if !t.trim().is_empty() => Ok(()),
        _ => Err(Error::invalid_field("title", "a todo needs a title")),
    }
}

#[ash_domain::change]
async fn mark_done(cs: &mut Changeset) -> Result<()> {
    cs.set_attribute("done", true);
    Ok(())
}

// ── 5. Authorization ─────────────────────────────────────────────────────────

/// Anyone may read and create; only the owner may change or delete a todo.
#[ash_domain::policy]
fn owner_writes(req: &PolicyRequest) -> Decision {
    if req.check != PolicyCheck::Operation {
        return Decision::NotApplicable;
    }
    if !matches!(req.kind, ActionKind::Update | ActionKind::Destroy) {
        return Decision::Allow;
    }
    let actor = req.actor.and_then(|a| a.get("id"));
    let owner = req.original().and_then(|row| row.get("owner"));
    match (actor, owner) {
        (Some(a), Some(o)) if a == o => Decision::Allow,
        _ => Decision::Forbid("only the owner may change this todo".into()),
    }
}

fn ctx() -> Context<Arc<InMemoryDataLayer>> {
    Context::new(Arc::new(InMemoryDataLayer::new()))
}

#[tokio::test]
async fn step_2_create_read_update_destroy() -> Result<()> {
    // ── 2. Build a domain and run actions ────────────────────────────────────
    let domain = Domain::builder().register::<Todo>().permissive().build();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));

    let todo = domain
        .create::<Todo>(&mut ctx, record! { title: "buy milk", owner: "ada" })
        .await?;
    assert!(!todo.id.is_empty()); // a primary key was generated
    assert!(!todo.done); // the default applied

    let fetched = domain.read::<Todo>(&ctx).get(todo.id.clone()).await?;
    assert_eq!(fetched.map(|t| t.title), Some("buy milk".to_string()));

    let todo = domain
        .update::<Todo>(&mut ctx, todo.id, record! { priority: 2 })
        .await?;
    assert_eq!(todo.priority, 2);

    domain.destroy::<Todo>(&mut ctx, todo.id).await?;
    Ok(())
}

#[tokio::test]
async fn step_3_filter_sort_and_page() -> Result<()> {
    let domain = Domain::builder().register::<Todo>().permissive().build();
    let mut ctx = ctx();
    for (title, priority) in [("a", 1), ("b", 5), ("c", 3)] {
        domain
            .create::<Todo>(
                &mut ctx,
                record! { title: title, owner: "ada", priority: priority },
            )
            .await?;
    }

    // ── 3. Filter, sort, and page ────────────────────────────────────────────
    let urgent: Vec<Todo> = domain
        .read::<Todo>(&ctx)
        .filter(filter!(Todo: !done && priority >= 3))
        .sort_desc(field!(Todo: priority))
        .await?;
    assert_eq!(
        urgent.iter().map(|t| t.title.as_str()).collect::<Vec<_>>(),
        ["b", "c"]
    );

    let page = domain
        .read::<Todo>(&ctx)
        .sort_asc(field!(Todo: title))
        .limit(2)
        .page()
        .await?;
    assert_eq!(page.rows().len(), 2);
    let next = domain
        .read::<Todo>(&ctx)
        .sort_asc(field!(Todo: title))
        .limit(2)
        .after(page.cursor().cloned().expect("more rows"))
        .page()
        .await?;
    assert_eq!(next.rows().len(), 1);
    Ok(())
}

#[tokio::test]
async fn step_4_behaviour_on_actions() -> Result<()> {
    let domain = Domain::builder().register::<Todo>().permissive().build();
    let mut ctx = ctx();

    let blank = domain
        .create::<Todo>(&mut ctx, record! { title: " ", owner: "ada" })
        .await;
    assert!(matches!(blank, Err(Error::Invalid { .. })));

    let todo = domain
        .create::<Todo>(&mut ctx, record! { title: "ship", owner: "ada" })
        .await?;
    let done: Todo = domain
        .run::<Todo>(
            &mut ctx,
            "complete",
            ActionInput::update(todo.id, record! {}),
        )
        .await?
        .into_data()?;
    assert!(done.done);
    Ok(())
}

#[tokio::test]
async fn step_5_authorization() -> Result<()> {
    let policies = PolicySet::new().with(ScopedPolicy::resource(
        "todo",
        "owner-writes",
        Arc::new(owner_writes),
    ));
    let domain = Domain::builder()
        .register::<Todo>()
        .policies(policies)
        .build();
    let layer = Arc::new(InMemoryDataLayer::new());

    // The actor is whatever record your auth layer produces.
    let mut ada = Context::new(layer.clone()).with_actor(record! { id: "ada" });
    let mut bo = Context::new(layer.clone()).with_actor(record! { id: "bo" });

    let todo = domain
        .create::<Todo>(&mut ada, record! { title: "ship", owner: "ada" })
        .await?;
    let denied = domain.destroy::<Todo>(&mut bo, todo.id.clone()).await;
    assert!(matches!(denied, Err(Error::Forbidden(_))));
    domain.destroy::<Todo>(&mut ada, todo.id).await?;

    // With no policy at all, everything is forbidden: default-deny.
    let closed = Domain::builder().register::<Todo>().build();
    assert!(matches!(
        closed.read::<Todo>(&ada).await,
        Err(Error::Forbidden(_))
    ));

    // `Admit` opens a scope explicitly; `Deny` closes one.
    let policies = PolicySet::new()
        .with(ScopedPolicy::resource("todo", "admit", Arc::new(Admit)))
        .with(ScopedPolicy::action(
            "todo",
            "destroy",
            "no-deletes",
            Arc::new(Deny("todos are forever".into())),
        ));
    let domain = Domain::builder()
        .register::<Todo>()
        .policies(policies)
        .build();
    let todo = domain
        .create::<Todo>(&mut ada, record! { title: "keep", owner: "ada" })
        .await?;
    assert!(matches!(
        domain.destroy::<Todo>(&mut ada, todo.id).await,
        Err(Error::Forbidden(_))
    ));
    Ok(())
}

// ── 6. Multitenancy ──────────────────────────────────────────────────────────

#[derive(Resource, Default, Debug)]
#[resource(name = "note", tenant = "org_id")]
struct Note {
    #[attribute(primary_key)]
    id: String,
    org_id: String,
    body: String,
}

#[tokio::test]
async fn step_6_multitenancy() -> Result<()> {
    let domain = Domain::builder().register::<Note>().permissive().build();
    let layer = Arc::new(InMemoryDataLayer::new());

    let mut acme = Context::new(layer.clone()).with_tenant("acme");
    let globex = Context::new(layer.clone()).with_tenant("globex");

    domain
        .create::<Note>(&mut acme, record! { body: "acme only" })
        .await?;
    assert_eq!(domain.read::<Note>(&acme).await?.len(), 1);
    assert_eq!(domain.read::<Note>(&globex).await?.len(), 0);
    Ok(())
}
