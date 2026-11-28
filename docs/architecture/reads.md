# Reads

**In short:** a read is a `Query`: which rows (a `Filter`), in what order, how
many, and from where. The core defines what every part means, so every data
layer returns the same rows for the same query.

## Building a read

```rust
let rows: Vec<Todo> = domain
    .read::<Todo>(&ctx)
    .filter(filter!(Todo: !done && priority >= 3))
    .sort_desc(field!(Todo: priority))
    .limit(20)
    .await?;
```

What you ask for decides what you get back:

| Request | Returns |
|---|---|
| plain | `Vec<Todo>` |
| `.with_report()` | the rows, plus a report of which fields were hidden |
| `.load("comments")`, `.aggregate(…)`, `.computed(…)` | rows with the extras attached (`Loaded<Todo>`) |
| `.get(id)` | one row, or `None` |
| `.page()` / `.offset_page()` | one page, plus how to get the next |
| `.explain()` | which policy would decide, without reading |

`domain.run::<R>(&mut ctx, "read", ActionInput::read(…))` also reads, but it
doesn't resolve loads, aggregates or computed fields, and refuses a query that
asks for them rather than ignoring them. Use `domain.read` for those.

## Filters

A `Filter` is a small, SQL-shaped condition: comparisons (`eq`, `ne`, `lt`,
`lte`, `gt`, `gte`), `is_in`, `is_null`, and `and` / `or` / `not`.

- **`filter!(Todo: …)`** writes one as a Rust condition. The compiler checks
  every field name and value type against the struct.
- **Nulls follow SQL rules.** Comparing anything with a null is *unknown*, so
  the row isn't returned. Use `is_null()` to match nulls.
- **The domain checks every filter before the store sees it.** A filter naming
  an attribute the resource doesn't declare fails with `Error::Invalid`. A
  data layer can therefore treat attribute names as safe column names.
- **Relationship filters** (`Filter::related("comments", …)`) are resolved by
  the domain before the store runs, so stores never deal with relationships.
  The related rows are read like a direct read of the related resource: under
  the caller's tenant, and only if the caller may read that resource.

`Query::params` is the one free-form part of a query: inputs for the action's
`Preparation` steps, such as a search term. Data layers ignore it.

## Every read is bounded

A read with no `limit` gets the domain's ceiling of 10,000 rows
(`DomainBuilder::max_rows`). If more rows than that match, the read **fails**
instead of quietly returning the first 10,000: a truncated answer looks
complete, and an error doesn't. Set a `limit`, page through, or raise the
ceiling. `unbounded_rows()` removes the ceiling deliberately.

The domain also checks the store kept to the limit: a store that returns more
rows than it was asked for fails the read.

## Sorting and paging

`sort_asc` / `sort_desc` set the order. Sort keys must be declared attributes.

- **The domain adds the primary key as the last sort key**, so the order never
  has ties. You don't need to add it yourself.
- **Nulls** come first in ascending order and last in descending order.

There are two ways to page:

- **Keyset (`.page()`, `.after(cursor)`)** — the default choice. A cursor
  remembers the last row's sort values, and the next page starts strictly after
  them. Pages don't skip or repeat rows, even while other rows are added or
  removed. (A row whose sort value changes between pages can move.)
- **Offset (`.offset_page()`, `.offset(n)`)** — for jumping straight to page
  *n*. Weaker: a row inserted or removed earlier in the order shifts every later
  row, so a page can repeat or miss one.

Both need a sort order, and a query can't use both at once. Both report
whether more rows follow without an extra request.

## Filtering and sorting on hidden fields

A caller who can't see a field mustn't learn it by filtering or sorting on it.

- **Filtering:** a hidden field counts as unknown, the way SQL treats a null.
  A row is returned only if the caller's filter is still definitely true. A
  `salary > 100` filter therefore returns no row whose salary the caller can't
  see, and `.with_report()` counts the rows held back (`withheld`).
- **Paging past withheld rows:** a page keeps reading until it is full, so
  withheld rows never end paging early, and a cursor never points at one.
- **Sorting** by a field that is hidden on any returned row fails with
  `Forbidden`, because the order alone would reveal the values.

Filters added by the action's own `Preparation` steps, and the tenant filter,
are trusted and unaffected.

## Relationship loads, aggregates, computed fields

These run after the main read, and only when asked for:

- **Loads** (`.load("comments.author")`) read the related rows, one query per
  level. Each level is authorized like a direct read of that resource and
  scoped to the caller's tenant. Nesting is limited to 4 levels by default
  (`max_load_depth`), because relationships can form cycles.
- **Aggregates** (`.aggregate("comment_count")`) are authorized like a read of
  the related resource. A store may compute them itself
  (`DataLayer::aggregate`); otherwise the domain loads the rows and computes
  them.
- **Computed fields** run on rows **after** hidden fields are removed, so a
  computed value can't reveal a field the caller may not see.

Loads authorize the related resource under its first declared `read` action.
To allow loading comments, allow that action.

## Typed queries

Sometimes a read should return a shape that isn't any stored resource: a
report, a join, a `GROUP BY`. That is a **typed query**:

1. Declare the result as a resource with `#[resource(read_only)]`.
2. Write the query against your concrete backend (`impl TypedQuery<B>`, or
   `#[derive(TypedQuery)]`).
3. Run it with `domain.query(&ctx, MyQuery)`.

The result is authorized and redacted like a read of the result resource. The
query itself is your code, so **it must apply tenancy itself**. The domain
refuses to run a typed query over a tenant-scoped result unless it declares
`tenant_aware`.
