# Context

**In short:** there are three scopes of state. The **domain** holds long-lived
shared clients. A **`Context`** holds one request's state. A
**`HandlerContext`** is a short-lived view handed to a generic action's
handler.

```mermaid
flowchart LR
  DC["Domain's shared clients<br/>(built once)"] --> DOM([Domain])
  CTX["Context&lt;B&gt;<br/>(one per request)"] --> DOM
  DOM -->|"for each handler run"| HC["HandlerContext"]
  HC -. "client::&lt;T&gt;()" .-> DC
  HC -. "reads actor, tenant" .-> CTX
```

## `Context<B>`: one request

Create one per request (or per job), and pass it to every action.

| It carries | Set with | Used for |
|---|---|---|
| the actor | `.with_actor(record)` | policies: who is asking |
| the tenant | `.with_tenant(id)` | tenant isolation |
| a cross-tenant flag | `.allow_cross_tenant()` | admin reads across tenants |
| a correlation id | `Context::with_id(…)` | logging and tracing |
| a typed bag | `.insert(value)` / `.get::<T>()` | passing values between your own code |
| a string bag | `.set_meta(key, value)` | serializable notes, such as trace ids |
| the backend `B` | `Context::new(backend)` | where the data lives |

- **The actor is just a `Record`.** The core has no user or session type: your
  auth layer verifies the request however it likes, then sets the actor.
- **Writes take `&mut Context` and reads take `&Context`.** Reads can therefore
  run concurrently over one context.

### The backend decides what a context can do

`B` is your choice. For storage it must be a `Store` (any `Arc` of a data layer
is one). A context whose backend isn't a store, such as `Context::new(())`,
simply has no CRUD methods available: the compiler stops you, not a runtime
error.

A real backend often bundles several things: a database pool, a cache, a
metrics handle. Implement `FromRef<AppState>` for each part, and
`ctx.extract::<Cache>()` pulls one out.

## The domain's shared clients

Long-lived clients (an HTTP client, a cache pool, a message producer) are
registered once when the domain is built:

```rust
let domain = Domain::builder()
    .client(http_client)
    .closable_client(db_pool)   // also shut down by `domain.close()`
    .build();
```

Handlers reach them with `ctx.client::<HttpClient>()`.

## `HandlerContext`: inside a generic action

A generic action's handler gets a `HandlerContext`. It gives the handler:

- **read-only request state:** the actor, tenant, id and meta;
- **the store**, through `store()`;
- **the shared clients**, through `client::<T>()`;
- **the domain itself**, for introspection;
- **a scratch bag** for anything the handler wants to report back. Its contents
  are merged into the caller's `Context` when the handler succeeds, and
  discarded when it fails.

The handler can't change the request's own state mid-action, and it can't keep
the `HandlerContext` after it returns; the compiler enforces both.
