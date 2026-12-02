# Events and extensions

**In short:** extensions are hooks that run around every action. Event handlers
are told after an action has happened. Both are registered once, on the domain
builder.

## Extensions

An `Extension` can hook into every action. Override only the hooks you need:

| Hook | When it runs |
|---|---|
| `before_action` | after authorization, before validation; may modify the change |
| `acquire` | at the same point; may take a lock held until the action ends |
| `after_action` | after the row is stored (inside the transaction, if any) |
| `before_read` / `after_read` | around the store read; `after_read` sees rows before fields are hidden |
| `on_denied` | when authorization refuses an action; for recording only |

Extensions are trusted code installed by the deployment. Their changes are not
re-authorized, so only install ones you would trust with unrestricted data.

Three ship with the crate, each behind a feature flag:

| Extension | Feature | What it does |
|---|---|---|
| state machine | `fsm` | rejects transitions a state machine doesn't allow (`ash-fsm`) |
| audit trail | `audit` | records every action, and every denial, to a tamper-evident log (`ash-log`) |
| single writer | `lock` | lets only one writer update a given row at a time (`ash-lock`) |

## Events

After each successful action, the domain builds a `DomainEvent` with the
resource, the action, its kind, the actor, the tenant, the affected records,
and a timestamp. It hands the event to each registered `EventHandler`:

```rust
Domain::builder().event_handler(Arc::new(MyHandler))
```

- **Handlers run after the commit, in order, in-process.** The first error
  stops the rest and becomes the action's result, even though the write itself
  succeeded.
- **Delivery isn't retried.** A handler that must not affect the caller should
  handle its own failures.
- **For delivery that can't be lost**, write the event into an outbox inside
  the transaction with an `EventStager`. See [Storage](storage.md#the-outbox).
- **To send an event that isn't tied to an action**, use the domain's
  `Emitter` (`domain.emitter()`, or `ctx.client::<Emitter>()` in a handler).

`Publisher` (send bytes to a topic) and `JobQueue` (enqueue a job) are traits
for the transports your handlers use; the crate doesn't ship implementations.
`DomainEvent::to_notification()` gives a smaller, serializable form for
publishing.

## Metrics

Register a `Metrics` sink, and the domain reports one sample per action:
resource, action, kind, outcome (`Committed`, `Denied` or `Errored`) and
duration. With no sink registered, nothing is measured.

## Tracing

With the `trace` feature, every action emits `tracing` spans and an event per
pipeline step (prepared, authorized or denied, stored, …). It is off until you
call `domain.enable_tracing()`. Spans carry names and kinds, never attribute
values, so traces don't leak data.

## Time and ids

- **`Clock`** stamps times. The default is the system clock; the `hlc` feature
  adds a hybrid logical clock (`ash-time`).
- **`IdGenerator`** creates a primary key when a create leaves it empty. The
  default creates UUIDv4s.

Swap either on the builder. An id generator can be a plain function from the
resource name (and key attribute) to the id:

```rust
fn prefixed(resource: &str, _pk: &str) -> String {
    format!("{resource}_{}", ulid::Ulid::new())
}

Domain::builder().id_generator(prefixed)
```

A closure works too, with its argument types written out
(`|resource: &str, _pk: &str| …`). The `sandbox` feature provides a manual
clock and seeded ids for tests that must repeat exactly.

## Shutdown

`domain.close()` stops new actions (they fail with `Error::Closing`), then
shuts down every client registered with `closable_client`, newest first. The
`flare` feature wraps this in an `ash-flare` supervisor worker.

## Testing side effects

The `sandbox` feature records every call your domain makes — writes, events,
audit entries — in one ordered log, and can inject failures into any of them.
Use it to check what happens when, for example, the database write succeeds
but the notification fails. See
[`examples/sandbox_side_effect.rs`](../../examples/sandbox_side_effect.rs).
