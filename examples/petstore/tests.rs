//! Tests against a real PostgreSQL, each in a schema of its own:
//!
//! ```sh
//! docker compose -f examples/petstore/compose.yaml up -d --wait
//! cargo test --example petstore -- --include-ignored
//! ```
//!
//! `DATABASE_URL` points them elsewhere. Without `--include-ignored` they are
//! reported as ignored, so a plain `cargo test` needs no database.

use std::sync::Arc;

use ash_domain::datalayer::conformance::Conformance;
use ash_domain::{Context, record};
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{Value as Json, json};
use sqlx::Row;
use tower::ServiceExt;

use crate::db::{Kind, PgStore, TABLES, Table};
use crate::domain::{self, Order, User};
use crate::{DATABASE_URL, api, env};

const KEY: &str = "test-key";

/// A store working in a new, empty schema called after the test.
async fn connect(name: &str, tables: &'static [Table]) -> PgStore {
    let url = env("DATABASE_URL", DATABASE_URL);
    let schema = format!("test_{name}_{}", std::process::id());
    let admin = PgStore::connect(&url, TABLES, None)
        .await
        .expect("PostgreSQL is running; see the module docs");
    for sql in [
        format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
        format!("CREATE SCHEMA {schema}"),
    ] {
        sqlx::query(&sql).execute(admin.pool()).await.unwrap();
    }
    PgStore::connect(&url, tables, Some(&schema)).await.unwrap()
}

struct Shop {
    router: Router,
    store: PgStore,
}

impl Shop {
    async fn open(name: &str) -> Self {
        let store = connect(name, TABLES).await;
        store.migrate().await.unwrap();
        let router = api::router(api::App {
            domain: Arc::new(domain::build()),
            store: store.clone(),
            api_key: KEY.into(),
        });
        Self { router, store }
    }

    async fn send(
        &self,
        method: &str,
        path: &str,
        key: Option<&str>,
        body: Option<Json>,
    ) -> (StatusCode, Json) {
        let mut request = Request::builder()
            .method(method)
            .uri(format!("/api/v3{path}"));
        if let Some(key) = key {
            request = request.header("api_key", key);
        }
        let body = match body {
            Some(json) => {
                request = request.header("content-type", "application/json");
                Body::from(json.to_string())
            }
            None => Body::empty(),
        };
        let response = self
            .router
            .clone()
            .oneshot(request.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let json = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Json::String(String::from_utf8_lossy(&bytes).into_owned()));
        (status, json)
    }

    /// Send as staff and require success.
    async fn ok(&self, method: &str, path: &str, body: Option<Json>) -> Json {
        let (status, json) = self.send(method, path, Some(KEY), body).await;
        assert_eq!(status, StatusCode::OK, "{method} {path}: {json}");
        json
    }

    /// The outbox, oldest first, as `(resource, action, payload)`.
    async fn events(&self) -> Vec<(String, String, Json)> {
        sqlx::query("SELECT resource, action, payload::text AS payload FROM events ORDER BY id")
            .fetch_all(self.store.pool())
            .await
            .unwrap()
            .iter()
            .map(|row| {
                let payload: String = row.get("payload");
                (
                    row.get("resource"),
                    row.get("action"),
                    serde_json::from_str(&payload).unwrap(),
                )
            })
            .collect()
    }

    async fn count(&self, table: &str) -> i64 {
        sqlx::query(&format!("SELECT count(*) AS n FROM {table}"))
            .fetch_one(self.store.pool())
            .await
            .unwrap()
            .get("n")
    }
}

fn doggie(id: i64) -> Json {
    json!({
        "id": id,
        "name": "doggie",
        "category": { "id": 1, "name": "Dogs" },
        "photoUrls": ["https://example.com/doggie.png"],
        "tags": [{ "id": 1, "name": "friendly" }],
        "status": "available"
    })
}

// ── the data layer ───────────────────────────────────────────────────────────

const SCRATCH: &[Table] = &[Table {
    resource: "scratch",
    name: "scratch",
    columns: &[
        ("id", Kind::Text),
        ("label", Kind::Text),
        ("__ash_conf_version", Kind::Int),
    ],
}];

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn the_layer_and_store_pass_the_conformance_kit() {
    let store = connect("conformance", SCRATCH).await;
    sqlx::query(
        "CREATE TABLE scratch (\
            id TEXT COLLATE \"C\" PRIMARY KEY, \
            label TEXT COLLATE \"C\", \
            __ash_conf_version BIGINT NOT NULL DEFAULT 0)",
    )
    .execute(store.pool())
    .await
    .unwrap();
    let kit = Conformance::new("scratch", "id");

    let layer = kit.check(ash_domain::Store::layer(&store)).await;
    assert!(layer.is_conformant(), "{layer}");
    assert!(layer.passed().contains(&"honours-conditional-write"));

    let transactions = kit.check_store(&store).await;
    assert!(transactions.is_conformant(), "{transactions}");
}

/// Cursor paging over a nullable column, which the domain allows and the layer
/// has to get right in both directions.
#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn cursor_paging_visits_every_row_once_with_nulls() {
    let shop = Shop::open("paging").await;
    let domain = domain::build();
    let mut ctx = Context::new(shop.store.clone()).with_actor(record! { role: "staff" });
    let names = [Some("b"), None, Some("a"), None, Some("b")];
    for (i, name) in names.into_iter().enumerate() {
        let row = record! {
            id: i as i64 + 1,
            username: format!("u{}", i + 1),
            first_name: name,
            password: "secret",
        };
        domain.create::<User>(&mut ctx, row).await.unwrap();
    }

    // Nulls first ascending, last descending; ties broken by id, the same way
    // round as the sort.
    for (descending, expected) in [(false, [2, 4, 3, 1, 5]), (true, [5, 1, 3, 4, 2])] {
        let mut seen = Vec::new();
        let mut cursor = None;
        loop {
            let read = domain.read::<User>(&ctx).limit(1);
            let mut read = if descending {
                read.sort_desc("first_name")
            } else {
                read.sort_asc("first_name")
            };
            if let Some(cursor) = cursor {
                read = read.after(cursor);
            }
            let page = read.page().await.unwrap();
            seen.extend(page.rows().iter().map(|u| u.id));
            cursor = page.cursor().cloned();
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(seen, expected, "descending: {descending}");
    }
}

// ── the outbox ───────────────────────────────────────────────────────────────

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn every_change_writes_one_event() {
    let shop = Shop::open("events").await;
    shop.ok("POST", "/pet", Some(doggie(10))).await;
    shop.ok("POST", "/pet/10?status=sold", None).await;
    shop.ok("DELETE", "/pet/10", None).await;

    let events = shop.events().await;
    let actions: Vec<_> = events
        .iter()
        .map(|(r, a, _)| (r.as_str(), a.as_str()))
        .collect();
    assert_eq!(
        actions,
        [("pet", "create"), ("pet", "update"), ("pet", "destroy")]
    );
    assert_eq!(events[0].2["status"], "available");
    assert_eq!(events[0].2["tags"][0]["name"], "friendly");
    assert_eq!(events[1].2["status"], "sold");
    // A destroy carries the row as it was.
    assert_eq!(events[2].2["name"], "doggie");

    let row = sqlx::query(
        "SELECT resource_id, kind, actor ->> 'role' AS role, \
                occurred_at > now() - interval '1 minute' AS recent \
         FROM events ORDER BY id LIMIT 1",
    )
    .fetch_one(shop.store.pool())
    .await
    .unwrap();
    assert_eq!(row.get::<i64, _>("resource_id"), 10);
    assert_eq!(row.get::<String, _>("kind"), "create");
    assert_eq!(row.get::<String, _>("role"), "staff");
    assert!(row.get::<bool, _>("recent"));
}

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn a_change_and_its_event_commit_together_or_not_at_all() {
    let shop = Shop::open("atomic").await;
    // Make the outbox insert fail, after the pet row has been written.
    sqlx::query("ALTER TABLE events ADD CONSTRAINT refuse CHECK (resource <> 'pet')")
        .execute(shop.store.pool())
        .await
        .unwrap();

    let (status, body) = shop.send("POST", "/pet", Some(KEY), Some(doggie(10))).await;
    assert!(!status.is_success(), "{body}");
    assert_eq!(shop.count("pet").await, 0, "the pet was rolled back");
    assert_eq!(shop.count("events").await, 0);
}

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn refused_writes_leave_no_rows_and_no_events() {
    let shop = Shop::open("refused").await;

    // No key, or the wrong one.
    for key in [None, Some("wrong")] {
        let (status, _) = shop.send("POST", "/pet", key, Some(doggie(10))).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    // Invalid: no photoUrls, a blank name, an unknown pet, a bad date.
    let (status, _) = shop
        .send("POST", "/pet", Some(KEY), Some(json!({ "name": "x" })))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let blank = json!({ "name": " ", "photoUrls": [] });
    let (status, _) = shop.send("POST", "/pet", Some(KEY), Some(blank)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, body) = shop
        .send("POST", "/store/order", None, Some(json!({ "petId": 99 })))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(shop.count("events").await, 0);

    shop.ok("POST", "/pet", Some(doggie(10))).await;
    let order = json!({ "petId": 10, "shipDate": "not a date" });
    let (status, body) = shop.send("POST", "/store/order", None, Some(order)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    // A duplicate id.
    let (status, _) = shop.send("POST", "/pet", Some(KEY), Some(doggie(10))).await;
    assert_eq!(status, StatusCode::CONFLICT);
    // Updating a pet that isn't there.
    let (status, _) = shop.send("PUT", "/pet", Some(KEY), Some(doggie(11))).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    assert_eq!(shop.count("pet").await, 1);
    assert_eq!(shop.count("orders").await, 0);
    assert_eq!(shop.count("events").await, 1, "only the one pet create");
}

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn a_batch_of_users_is_all_or_nothing() {
    let shop = Shop::open("batch").await;
    let user = |name: &str| json!({ "username": name, "password": "secret" });

    let duplicate = json!([user("ada"), user("bo"), user("ada")]);
    let (status, body) = shop
        .send("POST", "/user/createWithList", None, Some(duplicate))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(shop.count("users").await, 0);
    assert_eq!(shop.count("events").await, 0);

    shop.ok(
        "POST",
        "/user/createWithList",
        Some(json!([user("ada"), user("bo")])),
    )
    .await;
    assert_eq!(shop.count("users").await, 2);
    assert_eq!(shop.count("events").await, 2, "one per row");
}

// ── the API ──────────────────────────────────────────────────────────────────

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn passwords_are_hashed_and_never_leave() {
    let shop = Shop::open("users").await;
    let user = json!({ "username": "ada", "firstName": "Ada", "password": "s3cret" });
    let created = shop.ok("POST", "/user", Some(user)).await;
    let read = shop.ok("GET", "/user/ada", None).await;
    for body in [&created, &read] {
        assert!(body.get("password").is_none(), "{body}");
    }

    let hash: String = sqlx::query("SELECT password FROM users")
        .fetch_one(shop.store.pool())
        .await
        .unwrap()
        .get("password");
    assert!(hash.starts_with("$argon2"), "{hash}");

    let login = |password: &str| format!("/user/login?username=ada&password={password}");
    let (status, _) = shop.send("GET", &login("s3cret"), None, None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = shop.send("GET", &login("wrong"), None, None).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // A partial update keeps the password; a new one is hashed too.
    shop.ok("PUT", "/user/ada", Some(json!({ "phone": "123" })))
        .await;
    let (status, _) = shop.send("GET", &login("s3cret"), None, None).await;
    assert_eq!(status, StatusCode::OK);
    shop.ok("PUT", "/user/ada", Some(json!({ "password": "n3w" })))
        .await;
    let (status, _) = shop.send("GET", &login("n3w"), None, None).await;
    assert_eq!(status, StatusCode::OK);
    shop.ok("GET", "/user/logout", None).await;
    shop.ok("DELETE", "/user/ada", None).await;

    let events = shop.events().await;
    assert_eq!(events.len(), 4, "create, two updates, destroy");
    for (_, _, payload) in events {
        assert!(payload.get("password").is_none(), "{payload}");
    }
}

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn the_pet_and_store_operations() {
    let shop = Shop::open("store").await;
    let added = shop.ok("POST", "/pet", Some(doggie(10))).await;
    assert_eq!(added, doggie(10));
    // Without an id, one is generated.
    let cat = json!({ "name": "cat", "photoUrls": [], "status": "pending" });
    let cat = shop.ok("POST", "/pet", Some(cat)).await;
    assert!(cat["id"].as_i64().unwrap() > 10, "{cat}");

    assert_eq!(shop.ok("GET", "/pet/10", None).await["name"], "doggie");
    let pending = shop
        .ok("GET", "/pet/findByStatus?status=pending", None)
        .await;
    assert_eq!(pending.as_array().unwrap().len(), 1);
    assert_eq!(pending[0]["name"], "cat");
    let tagged = shop
        .ok("GET", "/pet/findByTags?tags=friendly&tags=other", None)
        .await;
    assert_eq!(tagged.as_array().unwrap().len(), 1);
    assert_eq!(tagged[0]["id"], 10);
    assert_eq!(
        shop.ok("GET", "/store/inventory", None).await,
        json!({ "available": 1, "pending": 1 })
    );

    // PUT replaces: the category left out is cleared.
    let replaced = json!({ "id": 10, "name": "rex", "photoUrls": [] });
    let replaced = shop.ok("PUT", "/pet", Some(replaced)).await;
    assert_eq!(replaced["name"], "rex");
    assert!(replaced.get("category").is_none(), "{replaced}");
    assert_eq!(replaced["tags"], json!([]));

    let uploaded = shop
        .send("POST", "/pet/10/uploadImage", Some(KEY), Some(json!("png")))
        .await;
    assert_eq!(uploaded.0, StatusCode::OK, "{}", uploaded.1);
    let image = shop.events().await.pop().unwrap();
    assert_eq!(image.0, "pet_image");
    assert_eq!(image.2["content"]["bytes"], 5, "only the size is published");

    // Orders.
    let order = json!({ "id": 1, "petId": 10, "shipDate": "2026-12-01T10:00:00+02:00" });
    let placed = shop.ok("POST", "/store/order", Some(order)).await;
    assert_eq!(placed["status"], "placed");
    assert_eq!(placed["quantity"], 1);
    assert_eq!(placed["shipDate"], "2026-12-01T08:00:00.000000Z");
    let domain = domain::build();
    let ctx = Context::new(shop.store.clone());
    let stored = domain.read::<Order>(&ctx).get(1).await.unwrap().unwrap();
    assert_eq!(stored.pet_id, 10);
    assert_eq!(shop.ok("GET", "/store/order/1", None).await["petId"], 10);

    let (status, _) = shop.send("DELETE", "/pet/10", Some(KEY), None).await;
    assert_eq!(status, StatusCode::CONFLICT, "it has an order");
    shop.ok("DELETE", "/store/order/1", None).await;
    shop.ok("DELETE", "/pet/10", None).await;
    assert_eq!(shop.count("pet_image").await, 0, "images go with the pet");
    let (status, _) = shop.send("GET", "/pet/10", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
