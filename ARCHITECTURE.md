# Architecture

> New to `ash-domain`? Start with [QUICKSTART.md](QUICKSTART.md). This page is a
> map of how the pieces fit; each topic has its own short page under
> [`docs/architecture/`](docs/architecture).

## The big picture

You describe your domain as **resources**: structs with attributes, actions and
rules. A **`Domain`** holds the resources and runs their actions. Each request
runs through a **`Context`**, which carries who is acting, which tenant they
belong to, and where the data lives.

Everything the core does not decide for you is a **trait** you can implement:
storage (`DataLayer`), authorization (`Policy`), pipeline steps (`Change`,
`Validation`, …), hooks (`Extension`), events (`EventHandler`), time (`Clock`)
and ids (`IdGenerator`). The crate ships a simple default for each where one
makes sense — an in-memory store, the system clock, UUIDs — so it runs out of
the box.

```mermaid
flowchart TB
  subgraph app["Your application"]
    HTTP["HTTP handlers · jobs · CLI"]
  end
  subgraph core["ash-domain"]
    DOM["Domain<br/>runs actions"]
    RES["Resources<br/>attributes · actions · rules"]
  end
  subgraph traits["Traits you implement (or use the defaults)"]
    DL["DataLayer"]
    POL["Policy"]
    STEP["Change · Validation · Preparation"]
    EXT["Extension · EventHandler"]
  end
  subgraph infra["Your infrastructure"]
    DB["database"]
    AUTHZ["auth rules / policy engine"]
    MSG["queues · webhooks"]
  end
  HTTP --> DOM
  DOM --> RES
  DOM --> DL --> DB
  DOM --> POL --> AUTHZ
  DOM --> STEP
  DOM --> EXT --> MSG
```

## The life of one request

1. Your code calls `domain.create::<Todo>(&mut ctx, input)` (or `read`,
   `update`, `destroy`, or `run` for a named action).
2. The domain finds the action and prepares the change: the caller's input,
   defaults, the tenant, a new id, and any `Change` steps.
3. **Authorization runs.** Nothing else happens unless a policy allows the
   action.
4. Extensions and `Validation` steps run.
5. The data layer stores the change, inside a transaction if the store offers
   one.
6. Event handlers are told what happened, and the typed result is returned.

Reads follow the same idea: scope the query, authorize, read through the data
layer, hide any fields the caller may not see, then load relationships if
asked.

## Design rules

These hold everywhere, and explain most of the defaults:

- **Deny unless allowed.** An action with no policy allowing it is forbidden.
  Running open takes an explicit `.permissive()`.
- **Authorize first.** A denied caller learns nothing: no validation errors, no
  side effects, no storage access.
- **Never degrade silently.** When the system cannot do exactly what was asked
  — a read too large to return, a query part a store cannot run, a stale
  update — it returns an error instead of a different answer.
- **Catch mistakes early.** Misspelled fields, inconsistent relationships and
  misplaced pipeline steps fail at compile time or when the domain is built,
  not on some later request.
- **Bring your own engine.** The core defines what each thing means; your code
  and your infrastructure decide how it runs.

## Topics

| Page | What it covers |
|---|---|
| [Resources](docs/architecture/resources.md) | declaring resources, attributes, relationships, the registry and schema export |
| [Actions](docs/architecture/actions.md) | the action pipeline, step by step, for each kind of action |
| [Reads](docs/architecture/reads.md) | queries, filters, limits, sorting, paging, relationship loads, typed queries |
| [Authorization](docs/architecture/authorization.md) | policies, scopes, how decisions combine, field-level rules |
| [Tenancy](docs/architecture/tenancy.md) | how tenant isolation works and where it applies |
| [Storage](docs/architecture/storage.md) | the `DataLayer` contract, transactions, optimistic concurrency, the outbox |
| [Context](docs/architecture/context.md) | `Context`, shared clients, and what a handler can reach |
| [Events and extensions](docs/architecture/events-and-extensions.md) | hooks, events, metrics, tracing, time, ids, shutdown |
