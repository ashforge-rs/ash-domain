//! The same tests on both stores, each in a database of its own: a SQLite file,
//! or a PostgreSQL schema.
//!
//! ```sh
//! cargo test --example petstore                         # SQLite
//! docker compose -f examples/petstore/compose.yaml up -d --wait
//! cargo test --example petstore -- --include-ignored    # and PostgreSQL
//! ```
//!
//! A `postgres:` `DATABASE_URL` points the PostgreSQL tests elsewhere. Without
//! `--include-ignored` they are reported as ignored, so a plain `cargo test`
//! needs no database server.

use std::path::PathBuf;

use ash_domain::datalayer::conformance::Conformance;
use ash_domain::value::{Record, Value};
use ash_domain::{Context, Error, Query, Store, record};
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use clap::Parser;
use serde_json::{Value as Json, json};
use tower::ServiceExt;

use crate::cli::{self, Cli, Command};
use crate::db::{Db, Kind, StoreKind, TABLES, Table, to_json};
use crate::domain::{self, Order, User};
use crate::{DATABASE_URL, api, ops};

const KEY: &str = "test-key";

/// Define each test twice: on SQLite, and on PostgreSQL.
macro_rules! on_both_stores {
    ($($test:ident),* $(,)?) => {
        mod sqlite {
            $(
                #[tokio::test]
                async fn $test() {
                    super::$test(super::StoreKind::Sqlite).await;
                }
            )*
        }
        mod postgres {
            $(
                #[tokio::test]
                #[ignore = "needs PostgreSQL"]
                async fn $test() {
                    super::$test(super::StoreKind::Postgres).await;
                }
            )*
        }
    };
}

on_both_stores!(
    the_layer_and_store_pass_the_conformance_kit,
    cursor_paging_visits_every_row_once_with_nulls,
    every_change_writes_one_event,
    a_change_and_its_event_commit_together_or_not_at_all,
    refused_writes_leave_no_rows_and_no_events,
    a_batch_of_users_is_all_or_nothing,
    concurrent_writes_all_land,
    passwords_are_hashed_and_never_leave,
    the_pet_and_store_operations,
    the_cli_does_what_the_api_does,
    the_cli_user_commands,
    the_cli_is_held_to_the_same_rules,
);

/// A SQLite test database, removed when the test is done.
struct TempFile(PathBuf);

impl TempFile {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("petstore-test-{name}-{}.db", std::process::id()));
        let file = Self(path);
        file.remove();
        file
    }

    fn remove(&self) {
        for suffix in ["", "-wal", "-shm"] {
            let mut path = self.0.clone().into_os_string();
            path.push(suffix);
            // Usually there is nothing to remove.
            let _ = std::fs::remove_file(path);
        }
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        self.remove();
    }
}

/// A store of `kind` serving `tables`, in a new, empty place called after the
/// test. Keep the second value alive as long as the store.
async fn connect(kind: StoreKind, name: &str, tables: &'static [Table]) -> (Db, Option<TempFile>) {
    match kind {
        StoreKind::Sqlite => {
            let file = TempFile::new(name);
            let url = format!("sqlite:{}", file.0.display());
            (Db::sqlite(&url, tables).await.unwrap(), Some(file))
        }
        StoreKind::Postgres => {
            let url = std::env::var("DATABASE_URL")
                .ok()
                .filter(|url| url.starts_with("postgres"))
                .unwrap_or_else(|| DATABASE_URL.to_string());
            let schema = format!("test_{name}_{}", std::process::id());
            let admin = Db::postgres(&url, TABLES, None)
                .await
                .expect("PostgreSQL is running; see the module docs");
            let reset = format!("DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}");
            // Leaked to be `'static`: once per test.
            admin.execute(reset.leak()).await.unwrap();
            let db = Db::postgres(&url, tables, Some(&schema)).await.unwrap();
            (db, None)
        }
    }
}

struct Shop {
    router: Router,
    app: ops::App,
    store: Db,
    _file: Option<TempFile>,
}

impl Shop {
    async fn open(kind: StoreKind, name: &str) -> Self {
        let (store, file) = connect(kind, name, TABLES).await;
        store.migrate().await.unwrap();
        // Creating the tables again changes nothing.
        store.migrate().await.unwrap();
        let app = ops::App::new(store.clone(), KEY);
        let router = api::router(app.clone());
        Self {
            router,
            app,
            store,
            _file: file,
        }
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

    /// Run a command line as the binary would, with `stdin` piped to it.
    async fn cli(&self, args: &[&str], stdin: &str) -> ash_domain::Result<String> {
        let cli = Cli::try_parse_from(std::iter::once(&"petstore").chain(args))
            .unwrap_or_else(|e| panic!("{args:?}: {e}"));
        let Some(Command::Run(operation)) = cli.command else {
            panic!("{args:?} is not a one-off command");
        };
        let ctx = self.app.context(cli.api_key.as_deref());
        cli::run(&self.app, ctx, operation, &mut stdin.as_bytes()).await
    }

    /// Every stored row of `resource`, read past the domain and its policies.
    async fn rows(&self, resource: &str) -> Vec<Record> {
        let mut rows = self
            .store
            .layer()
            .read(&Query::new(resource))
            .await
            .unwrap();
        rows.sort_by_key(|row| row.get("id").and_then(Value::as_int));
        rows
    }

    /// The outbox, oldest first, as `(resource, action, payload)`.
    async fn events(&self) -> Vec<(String, String, Json)> {
        let text = |row: &Record, name: &str| {
            let value = row.get(name).and_then(Value::as_str);
            value.unwrap_or_default().to_string()
        };
        self.rows("events")
            .await
            .iter()
            .map(|row| {
                (
                    text(row, "resource"),
                    text(row, "action"),
                    to_json(row.get("payload").unwrap()),
                )
            })
            .collect()
    }

    async fn count(&self, resource: &str) -> usize {
        self.rows(resource).await.len()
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

async fn the_layer_and_store_pass_the_conformance_kit(kind: StoreKind) {
    let (store, _file) = connect(kind, "conformance", SCRATCH).await;
    let table = match kind {
        StoreKind::Postgres => {
            "CREATE TABLE scratch (\
                id TEXT COLLATE \"C\" PRIMARY KEY, \
                label TEXT COLLATE \"C\", \
                __ash_conf_version BIGINT NOT NULL DEFAULT 0)"
        }
        StoreKind::Sqlite => {
            "CREATE TABLE scratch (\
                id TEXT PRIMARY KEY, \
                label TEXT, \
                __ash_conf_version INTEGER NOT NULL DEFAULT 0) STRICT"
        }
    };
    store.execute(table).await.unwrap();
    let kit = Conformance::new("scratch", "id");

    let layer = kit.check(store.layer()).await;
    assert!(layer.is_conformant(), "{layer}");
    assert!(layer.passed().contains(&"honours-conditional-write"));

    let transactions = kit.check_store(&store).await;
    assert!(transactions.is_conformant(), "{transactions}");
}

/// Cursor paging over a nullable column, which the domain allows and the layer
/// has to get right in both directions.
async fn cursor_paging_visits_every_row_once_with_nulls(kind: StoreKind) {
    let shop = Shop::open(kind, "paging").await;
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

    // An offset needs no limit.
    let mut query = Query::new("user");
    query.offset = Some(2);
    let rest = shop.store.layer().read(&query).await.unwrap();
    assert_eq!(rest.len(), 3);
}

// ── the outbox ───────────────────────────────────────────────────────────────

async fn every_change_writes_one_event(kind: StoreKind) {
    let shop = Shop::open(kind, "events").await;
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

    let first = &shop.rows("events").await[0];
    let json = |name: &str| to_json(first.get(name).unwrap());
    assert_eq!(json("resource_id"), 10);
    assert_eq!(json("kind"), "create");
    assert_eq!(json("actor"), json!({ "role": "staff" }));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let at = first.get("occurred_at").and_then(Value::as_int).unwrap();
    assert!((now - at).abs() < 60_000, "{at} is not about {now}");
}

async fn a_change_and_its_event_commit_together_or_not_at_all(kind: StoreKind) {
    let shop = Shop::open(kind, "atomic").await;
    // Make the outbox insert fail, after the pet row has been written.
    shop.store.execute("DROP TABLE events").await.unwrap();

    let (status, body) = shop.send("POST", "/pet", Some(KEY), Some(doggie(10))).await;
    assert!(!status.is_success(), "{body}");
    assert_eq!(shop.count("pet").await, 0, "the pet was rolled back");
}

async fn refused_writes_leave_no_rows_and_no_events(kind: StoreKind) {
    let shop = Shop::open(kind, "refused").await;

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
    // Dates the database might read anyway are refused by the domain, as is one
    // that leaves the calendar once moved to UTC.
    for date in ["not a date", "tomorrow", "9999-12-31T23:00:00-05:00"] {
        let order = json!({ "petId": 10, "shipDate": date });
        let (status, body) = shop.send("POST", "/store/order", None, Some(order)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{date}: {body}");
    }
    // A duplicate id.
    let (status, _) = shop.send("POST", "/pet", Some(KEY), Some(doggie(10))).await;
    assert_eq!(status, StatusCode::CONFLICT);
    // Updating a pet that isn't there.
    let (status, _) = shop.send("PUT", "/pet", Some(KEY), Some(doggie(11))).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    assert_eq!(shop.count("pet").await, 1);
    assert_eq!(shop.count("order").await, 0);
    assert_eq!(shop.count("events").await, 1, "only the one pet create");
}

async fn a_batch_of_users_is_all_or_nothing(kind: StoreKind) {
    let shop = Shop::open(kind, "batch").await;
    let user = |name: &str| json!({ "username": name, "password": "secret" });

    let duplicate = json!([user("ada"), user("bo"), user("ada")]);
    let (status, body) = shop
        .send("POST", "/user/createWithList", None, Some(duplicate))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(shop.count("user").await, 0);
    assert_eq!(shop.count("events").await, 0);

    shop.ok(
        "POST",
        "/user/createWithList",
        Some(json!([user("ada"), user("bo")])),
    )
    .await;
    assert_eq!(shop.count("user").await, 2);
    assert_eq!(shop.count("events").await, 2, "one per row");
}

async fn concurrent_writes_all_land(kind: StoreKind) {
    let shop = Shop::open(kind, "concurrent").await;
    let adds = (1..=25).map(|id| shop.send("POST", "/pet", Some(KEY), Some(doggie(id))));
    for (status, body) in futures::future::join_all(adds).await {
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    assert_eq!(shop.count("pet").await, 25);
    assert_eq!(shop.count("events").await, 25);
}

// ── the API ──────────────────────────────────────────────────────────────────

async fn passwords_are_hashed_and_never_leave(kind: StoreKind) {
    let shop = Shop::open(kind, "users").await;
    let user = json!({ "username": "ada", "firstName": "Ada", "password": "s3cret" });
    let created = shop.ok("POST", "/user", Some(user)).await;
    let read = shop.ok("GET", "/user/ada", None).await;
    for body in [&created, &read] {
        assert!(body.get("password").is_none(), "{body}");
    }

    let users = shop.rows("user").await;
    let hash = users[0].get("password").and_then(Value::as_str).unwrap();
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

async fn the_pet_and_store_operations(kind: StoreKind) {
    let shop = Shop::open(kind, "store").await;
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

// ── the command line ─────────────────────────────────────────────────────────

/// A command that must succeed and print JSON.
async fn printed(shop: &Shop, args: &[&str], stdin: &str) -> Json {
    let output = shop.cli(args, stdin).await.unwrap();
    serde_json::from_str(&output).unwrap_or_else(|e| panic!("{args:?}: {e}: {output}"))
}

async fn the_cli_does_what_the_api_does(kind: StoreKind) {
    let shop = Shop::open(kind, "cli").await;
    let staff = ["--api-key", KEY];
    let as_staff = |args: &[&'static str]| [&staff[..], args].concat();

    let added = printed(
        &shop,
        &as_staff(&[
            "pet",
            "add",
            "--id",
            "10",
            "--name",
            "doggie",
            "--category",
            "1:Dogs",
            "--photo-url",
            "https://example.com/doggie.png",
            "--tag",
            "1:friendly",
        ]),
        "",
    )
    .await;
    // The same pet, in the same shape, as the API would add and return it.
    assert_eq!(added, doggie(10));
    assert_eq!(shop.ok("GET", "/pet/10", None).await, added);

    let set = printed(
        &shop,
        &as_staff(&["pet", "set", "10", "--status", "sold"]),
        "",
    )
    .await;
    assert_eq!(set["status"], "sold");
    assert_eq!(set["name"], "doggie");
    let found = printed(&shop, &["pet", "find-by-status", "sold"], "").await;
    assert_eq!(found[0]["id"], 10);
    let tagged = printed(&shop, &["pet", "find-by-tags", "friendly"], "").await;
    assert_eq!(tagged[0]["id"], 10);
    assert_eq!(
        printed(&shop, &["store", "inventory"], "").await,
        json!({ "sold": 1 })
    );

    let replaced = printed(
        &shop,
        &as_staff(&["pet", "update", "10", "--name", "rex"]),
        "",
    )
    .await;
    assert_eq!(replaced["name"], "rex");
    assert_eq!(replaced["status"], "available", "replaced, not patched");
    assert!(replaced.get("category").is_none(), "{replaced}");

    let uploaded = shop
        .cli(&as_staff(&["pet", "upload-image", "10", "-"]), "png")
        .await
        .unwrap();
    assert_eq!(uploaded, "uploaded 3 bytes");

    let order = printed(&shop, &["store", "order", "10", "--id", "1"], "").await;
    assert_eq!(order["status"], "placed");
    assert_eq!(
        printed(&shop, &["store", "get-order", "1"], "").await,
        order
    );
    shop.cli(&as_staff(&["store", "delete-order", "1"]), "")
        .await
        .unwrap();
    shop.cli(&as_staff(&["pet", "delete", "10"]), "")
        .await
        .unwrap();
    let gone = shop.cli(&["pet", "get", "10"], "").await;
    assert!(matches!(gone, Err(Error::NotFound(_))), "{gone:?}");

    // Every change is in the outbox, just as if it had come over HTTP.
    let events = shop.events().await;
    let actions: Vec<_> = events.iter().map(|(r, a, _)| format!("{r}.{a}")).collect();
    assert_eq!(
        actions,
        [
            "pet.create",
            "pet.update",
            "pet.update",
            "pet_image.create",
            "order.create",
            "order.destroy",
            "pet.destroy",
        ]
    );
}

async fn the_cli_user_commands(kind: StoreKind) {
    let shop = Shop::open(kind, "cli_users").await;
    let staff = ["--api-key", KEY];

    let create = ["user", "create", "ada", "--password-stdin"];
    // The newline `echo` adds is not part of the password.
    let created = printed(&shop, &create, "s3cret\n").await;
    assert_eq!(created["username"], "ada");
    assert!(created.get("password").is_none(), "{created}");

    let login = ["user", "login", "ada"];
    assert_eq!(
        shop.cli(&login, "s3cret").await.unwrap(),
        "logged in as ada"
    );
    let wrong = shop.cli(&login, "wrong").await;
    assert!(matches!(wrong, Err(Error::Invalid { .. })), "{wrong:?}");

    let list = r#"[{"username": "bo", "password": "x"}, {"username": "cy", "password": "y"}]"#;
    let listed = printed(&shop, &["user", "create-with-list", "-"], list).await;
    assert_eq!(listed.as_array().unwrap().len(), 2);

    let update = [
        &staff[..],
        &[
            "user",
            "update",
            "ada",
            "--new-username",
            "eve",
            "--phone",
            "123",
        ],
    ]
    .concat();
    assert_eq!(printed(&shop, &update, "").await["phone"], "123");
    assert_eq!(
        printed(&shop, &["user", "get", "eve"], "").await["username"],
        "eve"
    );
    shop.cli(&[&staff[..], &["user", "delete", "eve"]].concat(), "")
        .await
        .unwrap();
    assert_eq!(
        shop.cli(&["user", "logout"], "").await.unwrap(),
        "logged out"
    );
    assert_eq!(shop.count("user").await, 2);
}

async fn the_cli_is_held_to_the_same_rules(kind: StoreKind) {
    let shop = Shop::open(kind, "cli_rules").await;
    let add = ["pet", "add", "--name", "doggie"];

    // No key, or the wrong one.
    let denied = shop.cli(&add, "").await;
    assert!(matches!(denied, Err(Error::Forbidden(_))), "{denied:?}");
    let denied = shop
        .cli(&[&["--api-key", "wrong"][..], &add].concat(), "")
        .await;
    assert!(matches!(denied, Err(Error::Forbidden(_))), "{denied:?}");
    // The domain's validations apply.
    let nameless = shop.cli(&["--api-key", KEY, "pet", "add"], "").await;
    assert!(
        matches!(nameless, Err(Error::Invalid { .. })),
        "{nameless:?}"
    );
    let no_password = shop.cli(&["user", "create", "ada"], "").await;
    assert!(
        matches!(no_password, Err(Error::Invalid { .. })),
        "{no_password:?}"
    );
    assert_eq!(shop.count("events").await, 0);
}
