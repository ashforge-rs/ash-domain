//! Benchmarks for the action pipeline over the in-memory layer, so they measure
//! the domain's own overhead rather than a database.
//!
//! Run with `cargo bench --bench pipeline`.

use std::sync::Arc;

use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{
    Admit, Context, Decision, Domain, PolicyCheck, PolicyRequest, PolicySet, Resource,
    ScopedPolicy, filter, record,
};
use criterion::{Criterion, criterion_group, criterion_main};

#[derive(Resource, Default, Debug)]
#[resource(name = "todo")]
struct Todo {
    #[attribute(primary_key)]
    id: String,
    title: String,
    owner: Option<String>, // hidden by a policy in one benchmark
    #[attribute(default = false)]
    done: bool,
    #[attribute(default = 0)]
    priority: i64,
}

/// Hides `owner` from everyone: forces the per-row, per-field redaction pass.
#[ash_domain::policy]
fn hide_owner(req: &PolicyRequest) -> Decision {
    match req.check {
        PolicyCheck::AttributeRead => Decision::Forbid("private".into()),
        _ => Decision::NotApplicable,
    }
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

/// A domain over `rows` todos, and the id of the first.
fn seeded(policies: PolicySet, rows: usize) -> (Domain, Arc<InMemoryDataLayer>, String) {
    let domain = Domain::builder()
        .register::<Todo>()
        .policies(policies)
        .build();
    let layer = Arc::new(InMemoryDataLayer::new());
    let seeder = Domain::builder().register::<Todo>().permissive().build();
    let first = rt().block_on(async {
        let mut ctx = Context::new(layer.clone());
        let mut first = String::new();
        for i in 0..rows {
            let t = seeder
                .create::<Todo>(
                    &mut ctx,
                    record! { title: format!("todo {i}"), owner: "ada", priority: (i % 10) as i64 },
                )
                .await
                .unwrap();
            if i == 0 {
                first = t.id;
            }
        }
        first
    });
    (domain, layer, first)
}

fn writes(c: &mut Criterion) {
    let rt = rt();
    let (domain, layer, first) = seeded(PolicySet::permissive(), 1);
    c.bench_function("create", |b| {
        b.to_async(&rt).iter(|| async {
            let mut ctx = Context::new(layer.clone());
            domain
                .create::<Todo>(&mut ctx, record! { title: "x", owner: "ada" })
                .await
                .unwrap()
        })
    });
    c.bench_function("update", |b| {
        b.to_async(&rt).iter(|| async {
            let mut ctx = Context::new(layer.clone());
            domain
                .update::<Todo>(&mut ctx, first.clone(), record! { priority: 3 })
                .await
                .unwrap()
        })
    });
}

fn reads(c: &mut Criterion) {
    let rt = rt();
    let (domain, layer, first) = seeded(PolicySet::permissive(), 1_000);
    let ctx = Context::new(layer.clone());
    c.bench_function("get by id (1k rows)", |b| {
        b.to_async(&rt)
            .iter(|| async { domain.read::<Todo>(&ctx).get(first.clone()).await.unwrap() })
    });
    c.bench_function("filtered read, 100 of 1k rows", |b| {
        b.to_async(&rt).iter(|| async {
            let rows: Vec<Todo> = domain
                .read::<Todo>(&ctx)
                .filter(filter!(Todo: priority == 3))
                .sort_asc("title")
                .await
                .unwrap();
            assert_eq!(rows.len(), 100);
            rows
        })
    });

    let policies = PolicySet::new()
        .with(ScopedPolicy::domain("admit", Arc::new(Admit)))
        .with(ScopedPolicy::attribute(
            "todo",
            "owner",
            "hide-owner",
            Arc::new(hide_owner),
        ));
    let (domain, layer, _) = seeded(policies, 1_000);
    let ctx = Context::new(layer);
    c.bench_function("filtered read with a field policy, 100 rows", |b| {
        b.to_async(&rt).iter(|| async {
            let rows: Vec<Todo> = domain
                .read::<Todo>(&ctx)
                .filter(filter!(Todo: priority == 3))
                .await
                .unwrap();
            assert_eq!(rows.len(), 100);
            rows
        })
    });
}

criterion_group!(benches, writes, reads);
criterion_main!(benches);
