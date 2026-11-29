# Petstore

The [Swagger Petstore](https://petstore3.swagger.io/) on ash-domain and
PostgreSQL. Every change writes an event to an `events` table **in the same
transaction** as the change.

## Run it

```sh
docker compose -f examples/petstore/compose.yaml up -d --wait
cargo run --example petstore
```

| Variable | Default |
|---|---|
| `DATABASE_URL` | `postgres://postgres:petstore@localhost:55432/petstore` |
| `PETSTORE_ADDR` | `127.0.0.1:8080` |
| `PETSTORE_API_KEY` | `special-key` |

The tables are created at startup ([`schema.sql`](schema.sql)). To start over:
`docker compose -f examples/petstore/compose.yaml down`.

## Try it

```sh
API=http://127.0.0.1:8080/api/v3

curl -s $API/pet -H 'api_key: special-key' -H 'content-type: application/json' \
  -d '{"id":10,"name":"doggie","photoUrls":["https://example.com/d.png"],"tags":[{"name":"friendly"}]}'

curl -s "$API/pet/findByStatus?status=available"
curl -s "$API/pet/findByTags?tags=friendly"

curl -s $API/store/order -H 'content-type: application/json' -d '{"petId":10}'
curl -s $API/store/inventory

curl -s -X POST "$API/pet/10?status=sold" -H 'api_key: special-key'

curl -s $API/user -H 'content-type: application/json' \
  -d '{"username":"ada","password":"s3cret"}'
curl -s "$API/user/login?username=ada&password=s3cret"
```

Then look at the outbox:

```sh
docker compose -f examples/petstore/compose.yaml exec postgres \
  psql -U postgres petstore \
  -c 'SELECT id, resource, resource_id, action, actor, payload FROM events ORDER BY id'
```

The four writes above (the pet, the order, the update and the user) are four
rows. Reads and logins write none.

## The outbox

[`outbox.rs`](outbox.rs) is an `EventStager`. The domain runs it inside the
write's transaction:

```text
begin → write the row → insert into events → commit
```

So there is never a change without its event, or an event without its change.
If the insert into `events` fails, the change is rolled back.

| Column | What it holds |
|---|---|
| `id` | assigned by the database; the order to publish in |
| `resource`, `resource_id` | which row changed |
| `action`, `kind` | `create`, `update` or `destroy` |
| `actor` | `{"role": "staff"}`, or null for an anonymous caller |
| `payload` | the row after the change (before it, for a destroy) |
| `occurred_at` | when it happened |

Password hashes are removed from payloads, and images appear only as a size.

**Not included:** a relay that publishes these rows. A relay would read them in
`id` order, publish each, and mark or delete it. Note that identity values are
assigned at insert, not at commit, so a relay must not assume that every row
below the highest `id` it has seen is already visible.

## Where things are

| File | What is in it |
|---|---|
| [`domain.rs`](domain.rs) | resources, validations, password hashing, policies, the `login` action |
| [`db.rs`](db.rs) | the PostgreSQL `DataLayer`, its transactional `Store`, and two typed queries (inventory, find by tags) |
| [`outbox.rs`](outbox.rs) | the `EventStager` |
| [`api.rs`](api.rs) | the HTTP handlers |
| [`tests.rs`](tests.rs) | the tests, including the conformance kit |

## Who may do what

| Anyone | Needs the `api_key` header |
|---|---|
| read pets, orders, users, inventory | add, change and delete pets; upload images |
| place an order | delete an order |
| sign up, log in | change and delete users |

## Differences from the hosted Petstore

All 19 operations are served under `/api/v3`, as JSON only (no XML or form
bodies). Beyond that:

- `login` checks the password but issues no session; there is no OAuth flow.
- Passwords are stored as Argon2 hashes and never returned.
- `createWithList` returns the list of users it created, all or none.
- A pet with orders can't be deleted (`409`).
- A missing row is `404`, invalid input `422`, a duplicate `409`. A request
  whose JSON or parameters don't parse gets the web framework's plain-text
  error.
- `findByStatus` and `findByTags` return at most 1,000 pets.

This is an example, not a hardened service: there is no TLS or rate limiting,
`login` takes the password in the query string because the API says so, and
anyone can read user profiles.

## Tests

Each test works in a PostgreSQL schema of its own.

```sh
docker compose -f examples/petstore/compose.yaml up -d --wait
cargo test --example petstore -- --include-ignored
```

A plain `cargo test` reports them as ignored and needs no database.
