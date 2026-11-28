# Actions

**In short:** every operation is an action of one kind: `create`, `read`,
`update`, `destroy` or `generic`. Each kind runs a fixed sequence of steps, and
authorization always comes first.

## Running an action

| You call | It runs |
|---|---|
| `domain.create::<R>(&mut ctx, input)` | the first `create` action `R` declares |
| `domain.create_many::<R>(&mut ctx, rows)` | the same, as one batch |
| `domain.update::<R>(&mut ctx, id, input)` | the first `update` action |
| `domain.destroy::<R>(&mut ctx, id)` | the first `destroy` action |
| `domain.read::<R>(&ctx)…` | the first `read` action, or another with `.action("name")` |
| `domain.run::<R>(&mut ctx, "name", input)` | any action, by name |

The typed verbs are shortcuts for `run`: same pipeline, same checks. `run`
returns an `ActionOutcome` with raw records; `.into_data()` turns it back into
your struct.

**An action does only what it declares.** The input must match the action's
kind (params for a create, an id and params for an update, an id for a
destroy). If it doesn't, the call fails with `Error::Invalid` before anything
runs. So a policy that allows a `create` action allows exactly creating.

## The write path: create and update

```mermaid
flowchart LR
  A["prepare<br/>input · changes · defaults<br/>tenant · id · version"] --> B["authorize"]
  B --> C["extensions<br/>before_action · locks"]
  C --> D["validations"]
  D --> E["store<br/>(in a transaction if available)"]
  E --> F["extensions<br/>after_action"]
  F --> G["commit"]
  G --> H["event handlers"]
```

1. **Prepare.** Merge the caller's input, run the action's `Change` steps, fill
   defaults, stamp the tenant, generate the primary key if it's missing, and set
   the next row version. An update first loads the current row and checks that
   it belongs to the caller's tenant.
2. **Authorize.** Policies see the change exactly as prepared. A denied caller
   gets `Forbidden` and nothing below runs. See
   [Authorization](authorization.md).
3. **Extensions, before.** Each extension's `before_action` runs, and may take a
   lock (`acquire`). Locks are held until the action ends.
4. **Validate.** The action's `Validation` steps run. Any one can reject the
   write with `Error::Invalid`.
5. **Store.** The data layer writes the row. If the store offers a transaction,
   this and the next step run inside it. See [Storage](storage.md).
6. **Extensions, after.** Each extension's `after_action` runs.
7. **Commit**, if there is a transaction. Event stagers (the outbox) run just
   before this.
8. **Events.** Event handlers are told what happened. See
   [Events and extensions](events-and-extensions.md).

A **destroy** follows the same path, but it has no input to change or
validate: it loads the row, checks its tenant, authorizes, runs the extensions,
and deletes.

### Why validation comes after authorization

A caller who isn't allowed to write shouldn't learn whether their input was
valid. So they always see `Forbidden`, never `Invalid`.

### Batches

`create_many` runs steps 1–4 for **every** row first, then writes all rows in
one `DataLayer::create_many` call. If any row is denied or invalid, nothing is
written. A batch is limited to 1,000 rows by default
(`DomainBuilder::max_batch`).

## The read path

1. **Prepare.** Scope the query to the caller's tenant, then run the action's
   `Preparation` steps.
2. **Authorize** the read.
3. **Extensions** run `before_read`.
4. **Read** through the data layer.
5. **Extensions** run `after_read`, then fields the caller may not see are
   hidden.
6. **Extras**, if asked for: relationship loads, aggregates and computed fields.

Details are in [Reads](reads.md).

## The generic path

A `generic` action is custom code that isn't plain CRUD. Its handler gets the
changeset and a `HandlerContext` (the store, the actor, shared clients; see
[Context](context.md)).

1. **Authorize.**
2. **Extensions** run `before_action`.
3. **The handler runs.**
4. **Event handlers** are told what happened.

## Steps you attach to actions

| Step | Runs on | Can |
|---|---|---|
| `Change` | create, update | modify the changeset, or reject it |
| `Validation` | create, update | reject the changeset (it can't modify it) |
| `Preparation` | read | narrow or adjust the query |
| `GenericHandler` | generic | be the action's whole body |

Attach them with `#[action(…)]` on a derived resource, or with
`ActionDef::change(…)` and friends on a hand-written one. Write each one as a
plain function with `#[ash_domain::change]`, `#[validation]`, `#[preparation]`
or `#[handler]`. The derive rejects a step on a kind that would never run it.

The core has **no built-in attribute validation**: no `required`, `min` or
`max` flags. Every rule is a `Validation` you write, so the rules live in one
place you control.

## Extensions are trusted code

Extensions are installed by the deployment, not chosen by the caller, so they
run *inside* the authorization check:

- `before_action` runs after authorization and may change the changeset, and
  those edits are **not** re-authorized;
- `after_read` sees rows **before** fields are hidden.

Only install extensions you would trust with unrestricted data.
