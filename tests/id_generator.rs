//! Primary keys from a user-supplied function, closure or type.
#![cfg(feature = "derive")]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{Context, Domain, IdGenerator, Resource, Value, record};

#[derive(Resource, Default, Debug)]
struct Todo {
    #[attribute(primary_key)]
    id: String,
    title: String,
}

fn ctx() -> Context<Arc<InMemoryDataLayer>> {
    Context::new(Arc::new(InMemoryDataLayer::new()))
}

/// A plain function: the resource name and a fixed suffix.
fn named(resource: &str, _pk: &str) -> String {
    format!("{resource}_fixed")
}

#[tokio::test]
async fn a_function_generates_ids() {
    let d = Domain::builder()
        .register::<Todo>()
        .id_generator(named)
        .permissive()
        .build();
    let todo = d
        .create::<Todo>(&mut ctx(), record! { title: "a" })
        .await
        .unwrap();
    assert_eq!(todo.id, "todo_fixed");
}

#[tokio::test]
async fn a_closure_with_state_generates_ids() {
    let next = Arc::new(AtomicU64::new(100));
    let counter = next.clone();
    let d = Domain::builder()
        .register::<Todo>()
        .id_generator(move |resource: &str, _pk: &str| {
            format!("{resource}-{}", counter.fetch_add(1, Ordering::Relaxed))
        })
        .permissive()
        .build();
    let mut ctx = ctx();
    let a = d
        .create::<Todo>(&mut ctx, record! { title: "a" })
        .await
        .unwrap();
    let b = d
        .create::<Todo>(&mut ctx, record! { title: "b" })
        .await
        .unwrap();
    assert_eq!((a.id.as_str(), b.id.as_str()), ("todo-100", "todo-101"));
}

#[tokio::test]
async fn a_type_implementing_the_trait_still_works() {
    struct Always(&'static str);
    impl IdGenerator for Always {
        fn next_id(&self, _resource: &str, _pk: &str) -> Value {
            Value::from(self.0)
        }
    }
    let d = Domain::builder()
        .register::<Todo>()
        .id_generator(Always("one"))
        .permissive()
        .build();
    let todo = d
        .create::<Todo>(&mut ctx(), record! { title: "a" })
        .await
        .unwrap();
    assert_eq!(todo.id, "one");
}

#[tokio::test]
async fn a_supplied_key_skips_the_generator() {
    let d = Domain::builder()
        .register::<Todo>()
        .id_generator(named)
        .permissive()
        .build();
    let todo = d
        .create::<Todo>(&mut ctx(), record! { id: "mine", title: "a" })
        .await
        .unwrap();
    assert_eq!(todo.id, "mine");
}
