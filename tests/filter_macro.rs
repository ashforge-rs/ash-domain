//! `filter!` and `field!`: compile-checked filters and attribute names, run
//! against a real domain.
#![cfg(feature = "derive")]

use std::sync::Arc;

use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{Context, Domain, Filter, Resource, ValueEnum, field, filter, record};

#[derive(ValueEnum, Clone, Copy, PartialEq, Debug, Default)]
enum Status {
    #[default]
    Open,
    Done,
}

#[derive(Resource, Default, Debug)]
#[resource(name = "task")]
#[relationship(
    name = "tags",
    has_many,
    destination = "tag",
    source = "id",
    destination_attr = "task_id"
)]
struct Task {
    #[attribute(primary_key)]
    id: String,
    title: String,
    priority: i64,
    #[attribute(enumerate)]
    status: Status,
    urgent: bool,
    owner: Option<String>,
}

#[derive(Resource, Default, Debug)]
#[resource(name = "tag")]
struct Tag {
    #[attribute(primary_key)]
    id: String,
    task_id: String,
    name: String,
}

async fn seeded() -> (Domain, Context<Arc<InMemoryDataLayer>>) {
    let d = Domain::builder()
        .register::<Task>()
        .register::<Tag>()
        .permissive()
        .build();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
    let tasks = [
        ("t1", "write docs", 1, Status::Open, false, Some("ada")),
        ("t2", "fix bug", 5, Status::Open, true, None),
        ("t3", "ship", 3, Status::Done, true, Some("bo")),
    ];
    for (id, title, priority, status, urgent, owner) in tasks {
        d.create::<Task>(
            &mut ctx,
            record! { id: id, title: title, priority: priority, status: status, urgent: urgent, owner: owner },
        )
        .await
        .unwrap();
    }
    d.create::<Tag>(
        &mut ctx,
        record! { id: "g1", task_id: "t3", name: "release" },
    )
    .await
    .unwrap();
    (d, ctx)
}

async fn ids(d: &Domain, ctx: &Context<Arc<InMemoryDataLayer>>, f: Filter) -> Vec<String> {
    let rows: Vec<Task> = d
        .read::<Task>(ctx)
        .filter(f)
        .sort_asc(field!(Task: id))
        .await
        .unwrap();
    rows.into_iter().map(|t| t.id).collect()
}

#[tokio::test]
async fn comparisons_and_connectives() {
    let (d, ctx) = seeded().await;
    let min = 3;
    assert_eq!(
        ids(&d, &ctx, filter!(Task: priority >= min)).await,
        ["t2", "t3"]
    );
    assert_eq!(
        ids(&d, &ctx, filter!(Task: urgent && priority < 5)).await,
        ["t3"]
    );
    assert_eq!(
        ids(&d, &ctx, filter!(Task: !urgent || priority == 5)).await,
        ["t1", "t2"]
    );
    assert_eq!(
        ids(
            &d,
            &ctx,
            filter!(Task: status == Status::Open && !(priority > 1))
        )
        .await,
        ["t1"]
    );
}

#[tokio::test]
async fn strings_options_and_nulls() {
    let (d, ctx) = seeded().await;
    // An owned `String` moves into the filter; the compile-time check only
    // borrows it, so no clone is needed.
    let wanted = String::from("ship");
    assert_eq!(ids(&d, &ctx, filter!(Task: title == wanted)).await, ["t3"]);
    assert_eq!(
        ids(&d, &ctx, filter!(Task: title != "ship")).await,
        ["t1", "t2"]
    );

    assert_eq!(
        ids(&d, &ctx, filter!(Task: owner == Some("ada".to_string()))).await,
        ["t1"]
    );
    assert_eq!(ids(&d, &ctx, filter!(Task: owner.is_null())).await, ["t2"]);
    assert_eq!(
        ids(&d, &ctx, filter!(Task: !owner.is_null())).await,
        ["t1", "t3"]
    );
}

#[tokio::test]
async fn sets_and_spliced_filters() {
    let (d, ctx) = seeded().await;
    let wanted = vec!["t1".to_string(), "t3".to_string()];
    assert_eq!(
        ids(&d, &ctx, filter!(Task: id.is_in(wanted))).await,
        ["t1", "t3"]
    );

    let released =
        filter!(Task: urgent && { Filter::related("tags", filter!(Tag: name == "release")) });
    assert_eq!(ids(&d, &ctx, released).await, ["t3"]);
}

#[test]
fn field_names_the_attribute() {
    assert_eq!(field!(Task: priority), "priority");
}
