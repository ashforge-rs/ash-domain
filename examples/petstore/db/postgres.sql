-- The Petstore tables. Applied at startup; every statement is idempotent.
--
-- Text columns use the "C" collation so the database orders strings byte by
-- byte, the way the domain does.

-- One at a time: two processes creating the same table at once can fail. The
-- statements of this script run as one transaction, which holds the lock.
SELECT pg_advisory_xact_lock(7238001);

CREATE TABLE IF NOT EXISTS pet (
    id         BIGINT PRIMARY KEY,
    name       TEXT COLLATE "C" NOT NULL,
    category   JSONB,
    photo_urls JSONB NOT NULL DEFAULT '[]',
    tags       JSONB NOT NULL DEFAULT '[]',
    status     TEXT COLLATE "C" NOT NULL
               CHECK (status IN ('available', 'pending', 'sold'))
);

CREATE TABLE IF NOT EXISTS pet_image (
    id       BIGINT PRIMARY KEY,
    pet_id   BIGINT NOT NULL REFERENCES pet (id) ON DELETE CASCADE,
    metadata TEXT COLLATE "C",
    content  BYTEA NOT NULL
);

-- "order" and "user" are reserved words, hence the plural table names.
CREATE TABLE IF NOT EXISTS orders (
    id        BIGINT PRIMARY KEY,
    pet_id    BIGINT NOT NULL REFERENCES pet (id),
    quantity  BIGINT NOT NULL CHECK (quantity > 0),
    ship_date TIMESTAMPTZ,
    status    TEXT COLLATE "C" NOT NULL
              CHECK (status IN ('placed', 'approved', 'delivered')),
    complete  BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS users (
    id          BIGINT PRIMARY KEY,
    username    TEXT COLLATE "C" NOT NULL UNIQUE,
    first_name  TEXT COLLATE "C",
    last_name   TEXT COLLATE "C",
    email       TEXT COLLATE "C",
    password    TEXT COLLATE "C",
    phone       TEXT COLLATE "C",
    user_status BIGINT
);

-- The outbox: one row per changed record, written in the same transaction as
-- the change itself. `id` gives a relay an order to publish in.
CREATE TABLE IF NOT EXISTS events (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    resource    TEXT COLLATE "C" NOT NULL,
    resource_id BIGINT NOT NULL,
    action      TEXT COLLATE "C" NOT NULL,
    kind        TEXT COLLATE "C" NOT NULL,
    actor       JSONB,
    payload     JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL
);
