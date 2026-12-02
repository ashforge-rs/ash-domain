//! Action futures must be `Send`, or they can't run in an HTTP handler or a
//! spawned task. This holds for every feature set; `trace` once broke it by
//! keeping a span guard across an `.await`.
//!
//! The check is the compiler's: if this file builds, the futures are `Send`.
#![cfg(feature = "derive")]

use std::sync::Arc;

use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{ActionInput, Context, Domain, Resource, record};

#[derive(Resource, Default, Debug)]
struct Note {
    #[attribute(primary_key)]
    id: String,
}

fn send<T: Send>(_: T) {}

#[test]
fn every_action_future_is_send() {
    let domain = Domain::builder().register::<Note>().permissive().build();
    let mut ctx = Context::new(Arc::new(InMemoryDataLayer::new()));

    send(domain.create::<Note>(&mut ctx, record! {}));
    send(domain.create_many::<Note>(&mut ctx, [record! {}]));
    send(domain.update::<Note>(&mut ctx, "n1", record! {}));
    send(domain.destroy::<Note>(&mut ctx, "n1"));
    send(domain.run::<Note>(&mut ctx, "create", ActionInput::create(record! {})));
    send(async { domain.read::<Note>(&ctx).await });
    send(domain.read::<Note>(&ctx).get("n1"));
    send(domain.read::<Note>(&ctx).sort_asc("id").limit(1).page());
}
