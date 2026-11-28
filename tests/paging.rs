//! Walking every page returns every row once, in the order of the unpaged read,
//! even when sort values tie or are null.
#![cfg(feature = "derive")]

use std::sync::Arc;

use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{
    Admit, Context, Decision, Domain, Error, PolicyCheck, PolicyRequest, PolicySet, Query,
    Resource, Result, ScopedPolicy, SortKey, record,
};

#[derive(Resource, Default, Debug)]
#[resource(name = "item")]
#[action(read, name = "by_group", prepare = by_group)]
struct Item {
    #[attribute(primary_key)]
    id: String,
    group: Option<String>,
    due: Option<i64>,
}

/// A preparation that supplies the sort itself.
#[ash_domain::preparation]
async fn by_group(q: &mut Query) -> Result<()> {
    q.sort.push(SortKey::asc("group"));
    Ok(())
}

type Ctx = Context<Arc<InMemoryDataLayer>>;

/// Seventeen rows with heavy ties and plenty of nulls in both sort fields.
async fn seeded() -> (Domain, Ctx) {
    let d = Domain::builder().register::<Item>().permissive().build();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
    for i in 0..17_i64 {
        let group = [Some("a"), Some("b"), None][(i % 3) as usize];
        let due = (i % 4 != 0).then_some(i % 5);
        d.create::<Item>(
            &mut ctx,
            record! { id: format!("{i:02}"), group: group, due: due },
        )
        .await
        .unwrap();
    }
    (d, ctx)
}

/// A read of every item, sorted by `$sort`: (attribute, descending) pairs.
/// (A macro because `Domain::read` returns a type a function can't name.)
macro_rules! sorted {
    ($d:expr, $ctx:expr, $sort:expr) => {{
        let mut read = $d.read::<Item>($ctx);
        for &(attribute, descending) in $sort {
            read = if descending {
                read.sort_desc(attribute)
            } else {
                read.sort_asc(attribute)
            };
        }
        read
    }};
}

async fn walk(d: &Domain, ctx: &Ctx, sort: &[(&str, bool)], size: u32) -> Vec<String> {
    let mut seen = Vec::new();
    let mut cursor = None;
    loop {
        let mut read = sorted!(d, ctx, sort).limit(size);
        if let Some(cursor) = cursor {
            read = read.after(cursor);
        }
        let page = read.page().await.unwrap();
        seen.extend(page.rows().iter().map(|i| i.id.clone()));
        assert!(seen.len() <= 17, "paging repeated rows: {seen:?}");
        cursor = page.cursor().cloned();
        if cursor.is_none() {
            return seen;
        }
    }
}

#[tokio::test]
async fn every_page_size_and_order_matches_the_unpaged_read() {
    let (d, ctx) = seeded().await;
    let orders: [&[(&str, bool)]; 7] = [
        &[("group", false)],
        &[("group", true)],
        &[("due", false)],
        &[("due", true)],
        &[("group", false), ("due", true)],
        &[("group", true), ("due", false)],
        &[("id", true)],
    ];
    for sort in orders {
        let all: Vec<Item> = sorted!(d, &ctx, sort).await.unwrap();
        let all: Vec<String> = all.into_iter().map(|i| i.id).collect();
        assert_eq!(all.len(), 17);
        for size in 1..=18 {
            assert_eq!(
                walk(&d, &ctx, sort, size).await,
                all,
                "sort {sort:?}, page size {size}"
            );
        }
    }
}

#[tokio::test]
async fn nulls_sort_first_ascending_and_last_descending() {
    let (d, ctx) = seeded().await;
    let up: Vec<Item> = d.read::<Item>(&ctx).sort_asc("due").await.unwrap();
    let down: Vec<Item> = d.read::<Item>(&ctx).sort_desc("due").await.unwrap();
    let nulls = up.iter().filter(|i| i.due.is_none()).count();
    assert!(up[..nulls].iter().all(|i| i.due.is_none()));
    assert!(up[nulls..].windows(2).all(|w| w[0].due <= w[1].due));
    assert!(down[17 - nulls..].iter().all(|i| i.due.is_none()));
    assert!(down[..17 - nulls].windows(2).all(|w| w[0].due >= w[1].due));
}

#[tokio::test]
async fn a_sort_added_by_a_preparation_pages_too() {
    let (d, ctx) = seeded().await;
    let mut seen = Vec::new();
    let mut cursor = None;
    loop {
        let mut read = d.read::<Item>(&ctx).action("by_group").limit(4);
        if let Some(cursor) = cursor {
            read = read.after(cursor);
        }
        let page = read.page().await.unwrap();
        seen.extend(page.rows().iter().map(|i| i.id.clone()));
        cursor = page.cursor().cloned();
        if cursor.is_none() {
            break;
        }
    }
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 17);
}

/// If the primary key is hidden there is no position to resume from, so paging
/// says so instead of returning wrong pages. A plain sorted read still works.
#[tokio::test]
async fn paging_with_a_hidden_primary_key_is_refused() {
    #[ash_domain::policy]
    fn hide_id(req: &PolicyRequest) -> Decision {
        match req.check {
            PolicyCheck::AttributeRead => Decision::Forbid("hidden".into()),
            _ => Decision::NotApplicable,
        }
    }
    #[derive(Resource, Default, Debug)]
    #[resource(name = "secret")]
    struct Secret {
        #[attribute(primary_key)]
        id: Option<String>,
        name: String,
    }
    let policies = PolicySet::new()
        .with(ScopedPolicy::domain("admit", Arc::new(Admit)))
        .with(ScopedPolicy::attribute(
            "secret",
            "id",
            "hide-id",
            Arc::new(hide_id),
        ));
    let d = Domain::builder()
        .register::<Secret>()
        .policies(policies)
        .build();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));
    for name in ["a", "b", "c"] {
        d.create::<Secret>(&mut ctx, record! { name: name })
            .await
            .unwrap();
    }
    let rows: Vec<Secret> = d.read::<Secret>(&ctx).sort_asc("name").await.unwrap();
    assert_eq!(rows.len(), 3);
    let page = d
        .read::<Secret>(&ctx)
        .sort_asc("name")
        .limit(1)
        .page()
        .await;
    assert!(matches!(page, Err(Error::Forbidden(_))));
}
