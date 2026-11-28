//! Behaviour attached through the derive: `#[action(… change / validate /
//! prepare / handler = …)]`, `#[resource(actions = …)]`, and the step
//! attributes (`#[ash_domain::change]` and friends).
#![cfg(feature = "derive")]

use std::sync::Arc;

use ash_domain::action::{ActionDef, Changeset};
use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{
    ActionInput, Context, Decision, Domain, Error, Filter, HandlerContext, PolicyCheck,
    PolicyRequest, PolicySet, Query, Record, Resource, Result, ScopedPolicy, Value,
};

#[ash_domain::change]
async fn mark_done(cs: &mut Changeset) -> Result<()> {
    cs.set_attribute("done", true);
    Ok(())
}

#[ash_domain::change]
async fn shout_title(cs: &mut Changeset) -> Result<()> {
    if let Some(t) = cs.attribute("title").and_then(Value::as_str) {
        let loud = t.to_uppercase();
        cs.set_attribute("title", loud);
    }
    Ok(())
}

#[ash_domain::validation]
async fn has_title(cs: &Changeset) -> Result<()> {
    match cs.attribute("title").and_then(Value::as_str) {
        Some(t) if !t.trim().is_empty() => Ok(()),
        _ => Err(Error::invalid_field("title", "title must not be blank")),
    }
}

#[ash_domain::preparation]
async fn only_open(query: &mut Query) -> Result<()> {
    query.add_filter(Filter::eq("done", false));
    Ok(())
}

#[ash_domain::handler]
async fn count_todos(_cs: &mut Changeset, ctx: &mut HandlerContext) -> Result<Value> {
    let store = ctx.store().ok_or_else(|| Error::invalid("needs a store"))?;
    let rows = store.layer().read(&Query::new("todo")).await?;
    Ok(Value::Int(rows.len() as i64))
}

/// Admits everything except destroys.
#[ash_domain::policy]
fn no_destroy(req: &PolicyRequest) -> Decision {
    match (req.check, req.kind) {
        (PolicyCheck::Operation, ash_domain::ActionKind::Destroy) => {
            Decision::Forbid("todos are forever".into())
        }
        (PolicyCheck::Operation, _) => Decision::Allow,
        _ => Decision::NotApplicable,
    }
}

fn archive_action() -> Vec<ActionDef> {
    vec![
        ActionDef::update("archive").change_lambda(|mut cs| async move {
            cs.set_attribute("title", "[archived]");
            Ok(cs)
        }),
    ]
}

#[derive(Resource, Default, Debug)]
#[resource(name = "todo", actions = archive_action)]
// Replaces the default `create`, giving it behaviour; steps run in order.
#[action(create, name = "create", validate = has_title, change = shout_title)]
#[action(update, name = "complete", change = mark_done)]
#[action(read, name = "open", prepare = only_open)]
#[action(generic, name = "count", handler = count_todos)]
struct Todo {
    #[attribute(primary_key)]
    id: String,
    title: String,
    #[attribute(default = false)]
    done: bool,
}

fn domain() -> Domain {
    Domain::builder().register::<Todo>().permissive().build()
}

fn ctx() -> Context<Arc<InMemoryDataLayer>> {
    Context::new(Arc::new(InMemoryDataLayer::new()))
}

#[test]
fn a_declared_action_replaces_the_default_of_the_same_name() {
    let names: Vec<String> = Todo::actions().into_iter().map(|a| a.name).collect();
    assert_eq!(
        names,
        [
            "create", "read", "update", "destroy", "complete", "open", "count", "archive"
        ]
    );
}

#[tokio::test]
async fn validations_and_changes_run_on_the_declared_create() {
    let d = domain();
    let mut ctx = ctx();

    let blank = d
        .create::<Todo>(&mut ctx, Record::from_iter([("title", "  ")]))
        .await;
    assert!(matches!(blank, Err(Error::Invalid { .. })), "{blank:?}");

    let todo = d
        .create::<Todo>(&mut ctx, Record::from_iter([("title", "ship it")]))
        .await
        .unwrap();
    assert_eq!(todo.title, "SHIP IT");
}

#[tokio::test]
async fn a_custom_update_runs_its_change() {
    let d = domain();
    let mut ctx = ctx();
    let todo = d
        .create::<Todo>(&mut ctx, Record::from_iter([("title", "a")]))
        .await
        .unwrap();

    let done: Todo = d
        .run::<Todo>(
            &mut ctx,
            "complete",
            ActionInput::update(todo.id, Record::new()),
        )
        .await
        .unwrap()
        .into_data()
        .unwrap();
    assert!(
        done.done,
        "the caller did not pass `done`; the change set it"
    );
}

#[tokio::test]
async fn a_custom_read_runs_its_preparation() {
    let d = domain();
    let mut ctx = ctx();
    let first = d
        .create::<Todo>(&mut ctx, Record::from_iter([("title", "a")]))
        .await
        .unwrap();
    d.create::<Todo>(&mut ctx, Record::from_iter([("title", "b")]))
        .await
        .unwrap();
    d.run::<Todo>(
        &mut ctx,
        "complete",
        ActionInput::update(first.id, Record::new()),
    )
    .await
    .unwrap();

    let open: Vec<Todo> = d.read::<Todo>(&ctx).action("open").await.unwrap();
    assert_eq!(open.len(), 1);
    assert!(!open[0].done);
}

#[tokio::test]
async fn a_generic_action_runs_its_handler() {
    let d = domain();
    let mut ctx = ctx();
    d.create::<Todo>(&mut ctx, Record::from_iter([("title", "a")]))
        .await
        .unwrap();
    let count = d
        .run::<Todo>(&mut ctx, "count", ActionInput::generic(Record::new()))
        .await
        .unwrap()
        .into_value()
        .unwrap();
    assert_eq!(count, Value::Int(1));
}

#[tokio::test]
async fn the_actions_hook_appends_hand_built_actions() {
    let d = domain();
    let mut ctx = ctx();
    let todo = d
        .create::<Todo>(&mut ctx, Record::from_iter([("title", "a")]))
        .await
        .unwrap();
    let archived: Todo = d
        .run::<Todo>(
            &mut ctx,
            "archive",
            ActionInput::update(todo.id, Record::new()),
        )
        .await
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(archived.title, "[archived]");
}

#[tokio::test]
async fn a_function_policy_gates_operations() {
    let d = Domain::builder()
        .register::<Todo>()
        .policies(PolicySet::new().with(ScopedPolicy::resource(
            "todo",
            "no-destroy",
            Arc::new(no_destroy),
        )))
        .build();
    let mut ctx = ctx();
    let todo = d
        .create::<Todo>(&mut ctx, Record::from_iter([("title", "a")]))
        .await
        .unwrap();
    let err = d.destroy::<Todo>(&mut ctx, todo.id).await.unwrap_err();
    assert!(matches!(err, Error::Forbidden(_)), "{err:?}");
}
