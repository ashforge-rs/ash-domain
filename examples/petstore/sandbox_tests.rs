//! The Petstore domain under the **sandbox**: no database and no server, with
//! every write, transaction and event recorded in order, time and ids fixed,
//! and failures injected on purpose.
//!
//! ```sh
//! cargo test --example petstore --features sandbox sandbox
//! # print the effect log of the first scenario
//! cargo test --example petstore --features sandbox a_write_and_its_event -- --nocapture
//! ```
//!
//! `tests.rs` shows that the real stores behave; these show what the domain
//! asks of a store, and what it does when the store fails.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::sandbox::{Effect, Sandbox, SpyLayer, TransactionalSpyStore};
use ash_domain::value::{Record, Value};
use ash_domain::{
    ActionInput, Context, DataLayer, Domain, Error, Query, Result, async_trait, record,
};

use crate::domain::{self, Order, Pet, PetStatus, User};

/// When every scenario happens.
const NOW: i64 = 1_700_000_000_000;

// ── the sandbox around the Petstore ──────────────────────────────────────────

/// The in-memory layer, numbering events as the databases' identity column does:
/// the outbox writes them without an id.
#[derive(Default)]
struct Numbered {
    rows: InMemoryDataLayer,
    last_event: AtomicI64,
}

#[async_trait]
impl DataLayer for Numbered {
    async fn create(&self, resource: &str, pk: &str, mut record: Record) -> Result<Record> {
        if resource == "events" && record.get(pk).is_none() {
            record.insert(pk, self.last_event.fetch_add(1, Ordering::SeqCst) + 1);
        }
        self.rows.create(resource, pk, record).await
    }

    async fn read(&self, query: &Query) -> Result<Vec<Record>> {
        self.rows.read(query).await
    }

    async fn get(&self, resource: &str, pk: &str, id: &Value) -> Result<Option<Record>> {
        self.rows.get(resource, pk, id).await
    }

    async fn update(
        &self,
        resource: &str,
        pk: &str,
        id: &Value,
        changes: &Record,
    ) -> Result<Record> {
        self.rows.update(resource, pk, id, changes).await
    }

    async fn destroy(&self, resource: &str, pk: &str, id: &Value) -> Result<()> {
        self.rows.destroy(resource, pk, id).await
    }
}

type Store = TransactionalSpyStore<SpyLayer<Numbered>>;

struct Shop {
    sb: Sandbox,
    domain: Domain,
    layer: Arc<SpyLayer<Numbered>>,
}

impl Shop {
    fn new() -> Self {
        let sb = Sandbox::new();
        sb.clock.set(NOW);
        // The Petstore's ids are integers; count them so they are predictable.
        let last_id = AtomicI64::new(0);
        let domain = domain::configure(sb.builder())
            .id_generator(move |_resource: &str, _pk: &str| {
                last_id.fetch_add(1, Ordering::SeqCst) + 1
            })
            .build();
        let layer = Arc::new(
            SpyLayer::new(Numbered::default(), sb.effects.clone()).with_faults(sb.faults.clone()),
        );
        Self { sb, domain, layer }
    }

    /// An anonymous caller, over a store with recorded transactions.
    fn anyone(&self) -> Context<Store> {
        Context::new(
            TransactionalSpyStore::over_spy(self.layer.clone(), self.sb.effects.clone())
                .with_faults(self.sb.faults.clone()),
        )
    }

    fn staff(&self) -> Context<Store> {
        self.anyone().with_actor(record! { role: "staff" })
    }

    /// What is durably stored, read behind the domain's back.
    async fn rows(&self, resource: &str) -> Vec<Record> {
        let mut rows = self.layer.read(&Query::new(resource)).await.unwrap();
        rows.sort_by_key(|row| row.get("id").and_then(Value::as_int));
        rows
    }

    /// The effect log as one short line per effect, in order.
    fn trail(&self) -> Vec<String> {
        self.sb.effects.all().iter().map(line).collect()
    }

    /// Fail every call `pick` chooses from now on.
    fn fail(&self, pick: impl Fn(&Effect) -> bool + Send + 'static) {
        self.sb
            .faults
            .set(move |call| pick(call).then(|| Error::data_layer("injected")));
    }

    /// Add pet 10 and forget that it happened, as a starting point.
    async fn with_a_pet() -> Self {
        let shop = Self::new();
        shop.domain
            .create::<Pet>(&mut shop.staff(), doggie(10))
            .await
            .unwrap();
        shop.sb.effects.clear();
        shop
    }
}

fn line(effect: &Effect) -> String {
    let text = |name: &str| effect.get_str(name).unwrap_or("?");
    let mut line = match effect.kind.as_str() {
        "write" => format!("{} {}", text("op"), text("resource")),
        "event" => format!("event {}.{}", text("resource"), text("action")),
        _ => text("op").to_string(),
    };
    if effect.get_str("outcome") != Some("ok") {
        line.push_str(&format!(" ({})", text("outcome")));
    }
    line
}

fn doggie(id: i64) -> Record {
    record! {
        id: id,
        name: "doggie",
        photo_urls: Value::List(Vec::new()),
        tags: Value::List(Vec::new()),
    }
}

fn map(value: Option<&Value>) -> Record {
    Record(value.and_then(Value::as_map).cloned().unwrap_or_default())
}

// ── what a write does ────────────────────────────────────────────────────────

#[tokio::test]
async fn a_write_and_its_event_share_one_transaction() -> Result<()> {
    let shop = Shop::new();
    shop.domain
        .create::<Pet>(&mut shop.staff(), doggie(10))
        .await?;
    shop.sb.effects.dump();

    assert_eq!(
        shop.trail(),
        [
            "begin",
            "create pet",
            "create events",
            "commit",
            // Post-commit handlers, after the row and its event are durable.
            "event pet.create",
        ]
    );
    // Both writes ran inside the transaction.
    ash_domain::expect_count!(shop.sb.effects, 2, "write", in_txn: true)?;

    let events = shop.rows("events").await;
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.get("resource_id"), Some(&Value::Int(10)));
    assert_eq!(event.get("kind"), Some(&Value::from("create")));
    assert_eq!(event.get("occurred_at"), Some(&Value::Int(NOW)));
    assert_eq!(map(event.get("actor")), record! { role: "staff" });
    let payload = map(event.get("payload"));
    assert_eq!(payload.get("name"), Some(&Value::from("doggie")));
    assert_eq!(payload.get("status"), Some(&Value::from("available")));
    Ok(())
}

#[tokio::test]
async fn updates_and_destroys_carry_the_right_row() -> Result<()> {
    let shop = Shop::with_a_pet().await;
    let mut staff = shop.staff();

    shop.sb.clock.advance(1_000);
    let sold = record! { status: PetStatus::Sold };
    shop.domain.update::<Pet>(&mut staff, 10, sold).await?;
    shop.sb.clock.advance(1_000);
    shop.domain.destroy::<Pet>(&mut staff, 10).await?;

    assert_eq!(
        shop.trail(),
        [
            "begin",
            "update pet",
            "create events",
            "commit",
            "event pet.update",
            "begin",
            "destroy pet",
            "create events",
            "commit",
            "event pet.destroy",
        ]
    );
    let events = shop.rows("events").await;
    // The first is the pet being added.
    let (update, destroy) = (&events[1], &events[2]);
    assert_eq!(update.get("occurred_at"), Some(&Value::Int(NOW + 1_000)));
    assert_eq!(destroy.get("occurred_at"), Some(&Value::Int(NOW + 2_000)));
    // An update carries the row after it; a destroy the row as it was.
    for event in [update, destroy] {
        let payload = map(event.get("payload"));
        assert_eq!(payload.get("status"), Some(&Value::from("sold")));
        assert_eq!(payload.get("name"), Some(&Value::from("doggie")));
    }
    Ok(())
}

#[tokio::test]
async fn a_batch_is_one_transaction_with_an_event_per_row() -> Result<()> {
    let shop = Shop::new();
    let users = [
        record! { username: "ada", password: "one" },
        record! { username: "bo", password: "two" },
    ];
    shop.domain
        .create_many::<User>(&mut shop.anyone(), users)
        .await?;

    assert_eq!(
        shop.trail(),
        [
            "begin",
            "create user",
            "create user",
            "create events",
            "create events",
            "commit",
            "event user.create",
            "event user.create",
        ]
    );
    ash_domain::expect_one!(shop.sb.effects, "txn", op: "commit", applied: 4i64)?;
    Ok(())
}

#[tokio::test]
async fn a_ship_date_is_stored_and_published_in_utc() -> Result<()> {
    let shop = Shop::with_a_pet().await;
    let order = record! { pet_id: 10, ship_date: "2026-12-01T10:00:00+02:00" };
    let placed = shop
        .domain
        .create::<Order>(&mut shop.anyone(), order)
        .await?;

    let utc = "2026-12-01T08:00:00.000000Z";
    assert_eq!(placed.ship_date.as_deref(), Some(utc));
    let event = shop.rows("events").await.pop().unwrap();
    assert_eq!(
        map(event.get("payload")).get("ship_date"),
        Some(&Value::from(utc))
    );
    // Anonymous callers may order; the event says nobody was signed in.
    assert_eq!(event.get("actor"), Some(&Value::Null));
    Ok(())
}

// ── secrets ──────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_password_is_never_stored_published_or_read_back() -> Result<()> {
    let shop = Shop::new();
    let ada = record! { username: "ada", password: "s3cret" };
    shop.domain.create::<User>(&mut shop.anyone(), ada).await?;

    // Nothing the domain sent to the store, or to a handler, holds it.
    for effect in shop.sb.effects.all() {
        assert!(!effect.to_string().contains("s3cret"), "{effect}");
    }
    let stored = shop.rows("user").await;
    let hash = stored[0].get("password").and_then(Value::as_str).unwrap();
    assert!(hash.starts_with("$argon2"), "{hash}");
    // The outbox drops even the hash.
    let event = &shop.rows("events").await[0];
    assert!(map(event.get("payload")).get("password").is_none());
    // And no caller reads it, staff included.
    for ctx in [shop.anyone(), shop.staff()] {
        let users = shop.domain.read::<User>(&ctx).await?;
        assert_eq!(users[0].password, None);
    }
    Ok(())
}

#[tokio::test]
async fn logging_in_writes_nothing() -> Result<()> {
    let shop = Shop::new();
    let ada = record! { username: "ada", password: "s3cret" };
    shop.domain.create::<User>(&mut shop.anyone(), ada).await?;
    shop.sb.effects.clear();

    let login =
        |password: &str| ActionInput::create(record! { username: "ada", password: password });
    let mut ctx = shop.anyone();
    shop.domain
        .run::<User>(&mut ctx, "login", login("s3cret"))
        .await?;
    let wrong = shop
        .domain
        .run::<User>(&mut ctx, "login", login("wrong"))
        .await;
    assert!(matches!(wrong, Err(Error::Invalid { .. })), "{wrong:?}");

    // No transaction and no outbox row; only the successful login is announced.
    assert_eq!(shop.trail(), ["event user.login"]);
    Ok(())
}

// ── refusals ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_refused_write_never_reaches_the_store() -> Result<()> {
    let shop = Shop::with_a_pet().await;

    // Not allowed, which is decided before the input is looked at.
    let mut anyone = shop.anyone();
    let added = shop
        .domain
        .create::<Pet>(&mut anyone, record! { name: " " })
        .await;
    assert!(matches!(added, Err(Error::Forbidden(_))), "{added:?}");
    let deleted = shop.domain.destroy::<Pet>(&mut anyone, 10).await;
    assert!(matches!(deleted, Err(Error::Forbidden(_))), "{deleted:?}");

    // Allowed, but invalid.
    let blank = record! { name: " ", photo_urls: Value::List(Vec::new()) };
    let pet = shop.domain.create::<Pet>(&mut shop.staff(), blank).await;
    assert!(matches!(pet, Err(Error::Invalid { .. })), "{pet:?}");
    for order in [
        record! { quantity: 1 },
        record! { pet_id: 10, quantity: 0 },
        record! { pet_id: 10, ship_date: "tomorrow" },
    ] {
        let placed = shop.domain.create::<Order>(&mut anyone, order).await;
        assert!(matches!(placed, Err(Error::Invalid { .. })), "{placed:?}");
    }
    let nameless = record! { username: "ada" };
    let user = shop.domain.create::<User>(&mut anyone, nameless).await;
    assert!(matches!(user, Err(Error::Invalid { .. })), "{user:?}");

    // Not one transaction was even opened.
    assert_eq!(shop.trail(), Vec::<String>::new());
    Ok(())
}

#[tokio::test]
async fn a_store_without_transactions_is_refused() {
    let shop = Shop::new();
    // The same layer, as a plain store: no `begin`, so no safe outbox.
    let mut ctx = Context::new(shop.layer.clone()).with_actor(record! { role: "staff" });
    let added = shop.domain.create::<Pet>(&mut ctx, doggie(10)).await;
    assert!(matches!(added, Err(Error::Unsupported(_))), "{added:?}");
    assert_eq!(shop.trail(), Vec::<String>::new());
}

// ── failures ─────────────────────────────────────────────────────────────────

/// Add a pet while `pick` fails the calls it chooses, and require that neither
/// the pet nor an event for it survives.
async fn nothing_survives(pick: impl Fn(&Effect) -> bool + Send + 'static) -> Vec<String> {
    let shop = Shop::new();
    shop.fail(pick);
    let added = shop
        .domain
        .create::<Pet>(&mut shop.staff(), doggie(10))
        .await;
    assert!(added.is_err(), "{added:?}");
    shop.sb.faults.clear();
    assert_eq!(shop.rows("pet").await, Vec::<Record>::new());
    assert_eq!(shop.rows("events").await, Vec::<Record>::new());
    shop.trail()
}

fn writes(resource: &'static str) -> impl Fn(&Effect) -> bool + Send + 'static {
    move |call| call.kind == "write" && call.get_str("resource") == Some(resource)
}

fn step(op: &'static str) -> impl Fn(&Effect) -> bool + Send + 'static {
    move |call| call.kind == "txn" && call.get_str("op") == Some(op)
}

#[tokio::test]
async fn a_failed_outbox_write_rolls_the_change_back() {
    let trail = nothing_survives(writes("events")).await;
    assert_eq!(
        trail,
        ["begin", "create pet", "create events (fault)", "rollback"]
    );
}

#[tokio::test]
async fn a_failed_row_write_publishes_nothing() {
    let trail = nothing_survives(writes("pet")).await;
    // The domain drops the transaction, which discards it.
    assert_eq!(trail, ["begin", "create pet (fault)"]);
}

#[tokio::test]
async fn a_failed_commit_publishes_nothing() {
    let trail = nothing_survives(step("commit")).await;
    assert_eq!(
        trail,
        ["begin", "create pet", "create events", "commit (fault)"]
    );
}

#[tokio::test]
async fn a_store_that_cannot_begin_is_not_written_to() {
    let trail = nothing_survives(step("begin")).await;
    assert_eq!(trail, ["begin (fault)"]);
}

#[tokio::test]
async fn one_failed_event_rolls_back_the_whole_batch() {
    let shop = Shop::new();
    // Only the second outbox write fails.
    let mut events = 0;
    shop.sb.faults.set(move |call| {
        writes("events")(call).then(|| events += 1);
        (events == 2).then(|| Error::data_layer("injected"))
    });
    let users = [
        record! { username: "ada", password: "one" },
        record! { username: "bo", password: "two" },
    ];
    let created = shop
        .domain
        .create_many::<User>(&mut shop.anyone(), users)
        .await;
    assert!(created.is_err(), "{created:?}");
    shop.sb.faults.clear();
    assert_eq!(shop.rows("user").await, Vec::<Record>::new());
    assert_eq!(shop.rows("events").await, Vec::<Record>::new());
}

#[tokio::test]
async fn the_outbox_keeps_the_event_when_a_handler_fails() {
    let shop = Shop::new();
    shop.fail(|call| call.kind == "event");
    let added = shop
        .domain
        .create::<Pet>(&mut shop.staff(), doggie(10))
        .await;

    // The caller is told of the failure, but the change happened...
    assert!(added.is_err(), "{added:?}");
    assert_eq!(shop.rows("pet").await.len(), 1);
    // ...and its event is safe in the outbox for a relay to publish.
    assert_eq!(shop.rows("events").await.len(), 1);
    assert_eq!(
        shop.trail().last().map(String::as_str),
        Some("event pet.create (fault)")
    );
}
