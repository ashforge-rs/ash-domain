# Petstore

The [Swagger Petstore](https://petstore3.swagger.io/) on ash-domain, on
PostgreSQL or SQLite, over HTTP or from the command line. Every change writes an
event to an `events` table **in the same transaction** as the change.

## Run it

With PostgreSQL (the default):

```sh
docker compose -f examples/petstore/compose.yaml up -d --wait
cargo run --example petstore
```

With SQLite, which needs no server:

```sh
PETSTORE_STORE=sqlite cargo run --example petstore
```

| Variable | Default |
|---|---|
| `PETSTORE_STORE` | `postgres`, or `sqlite` |
| `DATABASE_URL` | `postgres://postgres:petstore@localhost:55432/petstore`, or `sqlite:petstore.db` |
| `PETSTORE_ADDR` | `127.0.0.1:8080` |
| `PETSTORE_API_KEY` | `special-key` |

`--store` and `--database-url` do the same as the first two. `DATABASE_URL` must
match the store (`postgres:…` or `sqlite:…`), so unset one left over from the
other.

The tables are created at startup. To start over:
`docker compose -f examples/petstore/compose.yaml down`, or delete
`petstore.db`. The two databases don't share data.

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

## Command line

The same 19 operations, run against the database directly; no server needed.

```sh
petstore() { cargo run -q --example petstore -- "$@"; }
export PETSTORE_STORE=sqlite   # leave out for PostgreSQL

petstore --api-key special-key pet add --id 20 --name rex \
  --category Dogs --photo-url https://example.com/rex.png --tag friendly
petstore pet find-by-status available
petstore pet find-by-tags friendly

petstore store order 20 --quantity 2
petstore store inventory

petstore --api-key special-key pet set 20 --status sold

printf %s s3cret | petstore user create bo --password-stdin
printf %s s3cret | petstore user login bo
```

| HTTP | Command |
|---|---|
| `POST /pet` | `pet add` |
| `PUT /pet` | `pet update ID` |
| `POST /pet/{id}` | `pet set ID` |
| `GET /pet/findByStatus` | `pet find-by-status STATUS` |
| `GET /pet/findByTags` | `pet find-by-tags TAG…` |
| `GET /pet/{id}`, `DELETE` | `pet get ID`, `pet delete ID` |
| `POST /pet/{id}/uploadImage` | `pet upload-image ID FILE` |
| `GET /store/inventory` | `store inventory` |
| `POST /store/order` | `store order PET_ID` |
| `GET /store/order/{id}`, `DELETE` | `store get-order ID`, `store delete-order ID` |
| `POST /user` | `user create NAME --password-stdin` |
| `POST /user/createWithList` | `user create-with-list FILE` |
| `GET /user/login`, `/user/logout` | `user login NAME`, `user logout` |
| `GET /user/{name}`, `PUT`, `DELETE` | `user get NAME`, `user update NAME`, `user delete NAME` |

`petstore --help`, and `--help` after any command, list the options.

- Results print as the API's JSON, so you can pipe them to `jq`. Deletes,
  uploads, login and logout print a short line.
- A refused command prints `error: …` and exits `1`. A mistyped one exits `2`.
- Passwords are read from standard input, so they stay out of your shell
  history and the process list.
- `FILE` may be `-` for standard input. `--category` and `--tag` take `NAME` or
  `ID:NAME`.
- `--api-key` is compared with `PETSTORE_API_KEY`, as the server compares the
  header. It applies the same rules to both interfaces; it doesn't protect the
  database, which anyone with `DATABASE_URL` can already write to.

## Look at the events

After either of the above, on PostgreSQL:

```sh
docker compose -f examples/petstore/compose.yaml exec postgres \
  psql -U postgres petstore \
  -c 'SELECT id, resource, resource_id, action, actor, payload FROM events ORDER BY id'
```

On SQLite, with the `sqlite3` shell:

```sh
sqlite3 petstore.db \
  'SELECT id, resource, resource_id, action, actor, payload FROM events ORDER BY id'
```

Each write above is one row: from the HTTP requests, the pet, the order, the
update and the user. Commands write the same rows. Reads and logins write none.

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
`id` order, publish each, and mark or delete it. On PostgreSQL, identity values
are assigned at insert, not at commit, so a relay must not assume that every row
below the highest `id` it has seen is already visible. SQLite has one writer at a
time, so there `id` order is commit order.

## Two stores, one application

The domain, the operations and both interfaces don't know which database is
running. [`db/`](db) holds one SQL `DataLayer` for both:

| File | What is in it |
|---|---|
| [`db/sql.rs`](db/sql.rs) | the tables; filters, sorting and paging as SQL |
| [`db/layer.rs`](db/layer.rs) | the `DataLayer`, transactions, and two typed queries (inventory, find by tags) |
| [`db/postgres.rs`](db/postgres.rs), [`db/sqlite.rs`](db/sqlite.rs) | what differs: placeholders, conversions, JSON functions, how a transaction begins |
| [`db/postgres.sql`](db/postgres.sql), [`db/sqlite.sql`](db/sqlite.sql) | the schemas |
| [`db/mod.rs`](db/mod.rs) | `Db`, the store chosen at startup |

The stores behave the same, and the same tests run on both. What is stored
differs: SQLite keeps JSON and dates as text, and `events.occurred_at` as
milliseconds since the Unix epoch. `shipDate` is converted to UTC by the domain,
not the database, so both accept the same input and return the same text.

## Where things are

| File | What is in it |
|---|---|
| [`domain.rs`](domain.rs) | resources, validations, dates, password hashing, policies, the `login` action |
| [`db/`](db) | the two stores (above) |
| [`outbox.rs`](outbox.rs) | the `EventStager` |
| [`ops.rs`](ops.rs) | the 19 operations, shared by both interfaces |
| [`api.rs`](api.rs) | the HTTP handlers |
| [`cli.rs`](cli.rs) | the command line |
| [`tests.rs`](tests.rs) | the tests on real stores, including the conformance kit |
| [`sandbox_tests.rs`](sandbox_tests.rs) | the domain under the sandbox |

## Who may do what

| Anyone | Needs the `api_key` header or `--api-key` |
|---|---|
| read pets, orders, users, inventory | add, change and delete pets; upload images |
| place an order | delete an order |
| sign up, log in | change and delete users |

## Differences from the hosted Petstore

All 19 operations are served under `/api/v3`, as JSON only (no XML or form
bodies). Beyond that, for both interfaces where it applies:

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

Every database test runs on both stores, each in a database of its own (a SQLite
file in the temporary directory, or a PostgreSQL schema).

```sh
cargo test --example petstore                         # SQLite
docker compose -f examples/petstore/compose.yaml up -d --wait
cargo test --example petstore -- --include-ignored    # and PostgreSQL
```

A plain `cargo test` runs the SQLite ones and reports PostgreSQL's as ignored,
so it needs no database server.

### In the sandbox

[`sandbox_tests.rs`](sandbox_tests.rs) runs the same domain under ash-domain's
`sandbox`: no database, time and ids fixed, every write and transaction recorded
in order, and failures injected on purpose.

```sh
cargo test --example petstore --features sandbox sandbox
# print one scenario's effect log
cargo test --example petstore --features sandbox a_write_and_its_event -- --nocapture
```

A scenario asserts the whole sequence of what the domain did:

```text
begin → create pet → create events → commit → event pet.create
```

| Scenario | What survives |
|---|---|
| the outbox write fails | nothing: rolled back |
| the pet write fails | nothing |
| the commit fails, or `begin` does | nothing |
| the second event of a batch fails | no user and no event |
| a post-commit handler fails | the pet and its event, though the caller gets an error |
| the store has no transactions | nothing: the write is refused |

It also checks that a refused or invalid write never opens a transaction, and
that a password never reaches the store, an event or a reader in plain text.

These show what the domain asks of a store and what it does when the store
fails. They don't test SQL, constraints or the HTTP and command-line layers;
the tests above do.
