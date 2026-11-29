-- The Petstore tables in SQLite. The same shape as `postgres.sql`; JSON and
-- dates are TEXT, booleans and event times INTEGER. Applied at startup; every
-- statement is idempotent.

CREATE TABLE IF NOT EXISTS pet (
    id         INTEGER PRIMARY KEY,
    name       TEXT NOT NULL,
    category   TEXT,
    photo_urls TEXT NOT NULL DEFAULT '[]',
    tags       TEXT NOT NULL DEFAULT '[]',
    status     TEXT NOT NULL CHECK (status IN ('available', 'pending', 'sold'))
) STRICT;

CREATE TABLE IF NOT EXISTS pet_image (
    id       INTEGER PRIMARY KEY,
    pet_id   INTEGER NOT NULL REFERENCES pet (id) ON DELETE CASCADE,
    metadata TEXT,
    content  BLOB NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS orders (
    id        INTEGER PRIMARY KEY,
    pet_id    INTEGER NOT NULL REFERENCES pet (id),
    quantity  INTEGER NOT NULL CHECK (quantity > 0),
    ship_date TEXT, -- UTC, as the domain writes it, so text order is time order
    status    TEXT NOT NULL CHECK (status IN ('placed', 'approved', 'delivered')),
    complete  INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS users (
    id          INTEGER PRIMARY KEY,
    username    TEXT NOT NULL UNIQUE,
    first_name  TEXT,
    last_name   TEXT,
    email       TEXT,
    password    TEXT,
    phone       TEXT,
    user_status INTEGER
) STRICT;

-- The outbox. AUTOINCREMENT never reuses a number, and SQLite has one writer at
-- a time, so `id` order is commit order.
CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    resource    TEXT NOT NULL,
    resource_id INTEGER NOT NULL,
    action      TEXT NOT NULL,
    kind        TEXT NOT NULL,
    actor       TEXT,
    payload     TEXT NOT NULL,
    occurred_at INTEGER NOT NULL -- milliseconds since the Unix epoch
) STRICT;
