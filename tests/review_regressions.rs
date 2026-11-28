//! Regressions found in the authorization and tenancy review.
#![cfg(feature = "derive")]

use std::sync::{Arc, Mutex};

use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{
    ActionInput, Context, DataLayer, Domain, Error, Query, Record, Resource, Result, Value,
    async_trait, record,
};

#[derive(Resource, Default, Debug)]
#[resource(name = "note", tenant = "org_id")]
struct Note {
    #[attribute(primary_key)]
    id: String,
    org_id: String,
    body: String,
}

/// Records the tenant flags of every query it is handed.
#[derive(Default)]
struct Spy(InMemoryDataLayer, Mutex<Vec<(Option<Value>, bool)>>);

#[async_trait]
impl DataLayer for Spy {
    async fn create(&self, r: &str, pk: &str, rec: Record) -> Result<Record> {
        self.0.create(r, pk, rec).await
    }
    async fn read(&self, q: &Query) -> Result<Vec<Record>> {
        self.1
            .lock()
            .unwrap()
            .push((q.tenant.clone(), q.across_tenants));
        self.0.read(q).await
    }
    async fn get(&self, r: &str, pk: &str, id: &Value) -> Result<Option<Record>> {
        self.0.get(r, pk, id).await
    }
    async fn update(&self, r: &str, pk: &str, id: &Value, c: &Record) -> Result<Record> {
        self.0.update(r, pk, id, c).await
    }
    async fn destroy(&self, r: &str, pk: &str, id: &Value) -> Result<()> {
        self.0.destroy(r, pk, id).await
    }
}

/// A caller can't mark its own query cross-tenant or pick its tenant: a
/// partitioned store would have read every tenant's rows.
#[tokio::test]
async fn tenant_flags_come_from_the_context_not_the_query() {
    let d = Domain::builder().register::<Note>().permissive().build();
    let spy = Arc::new(Spy::default());
    let mut acme = Context::new(spy.clone()).with_tenant("acme");

    let mut q = Query::new("note");
    q.across_tenants = true;
    q.tenant = Some(Value::from("globex"));
    d.run::<Note>(&mut acme, "read", ActionInput::read(q))
        .await
        .unwrap();

    assert_eq!(*spy.1.lock().unwrap(), [(Some(Value::from("acme")), false)]);
}

/// An update that changed the primary key left two rows with the same key and
/// made the original unreachable.
#[tokio::test]
async fn an_update_cannot_change_the_primary_key() {
    let d = Domain::builder().register::<Note>().permissive().build();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new())).with_tenant("acme");
    d.create::<Note>(&mut ctx, record! { id: "a1", body: "one" })
        .await
        .unwrap();
    d.create::<Note>(&mut ctx, record! { id: "a2", body: "two" })
        .await
        .unwrap();

    let err = d
        .update::<Note>(&mut ctx, "a1", record! { id: "a2", body: "hijack" })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Invalid { .. }), "{err:?}");

    // Naming the same key is fine.
    let same = d
        .update::<Note>(&mut ctx, "a1", record! { id: "a1", body: "edited" })
        .await
        .unwrap();
    assert_eq!(same.body, "edited");

    let ids: Vec<String> = d
        .read::<Note>(&ctx)
        .sort_asc("id")
        .await
        .unwrap()
        .into_iter()
        .map(|n| n.id)
        .collect();
    assert_eq!(ids, ["a1", "a2"]);
}
