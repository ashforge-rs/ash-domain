# Tenancy

**In short:** mark a resource with a tenant attribute, set the tenant on each
request's context, and every action only sees that tenant's rows.

```rust
#[derive(Resource, Default)]
#[resource(name = "note", tenant = "org_id")]
struct Note {
    #[attribute(primary_key)]
    id: String,
    org_id: String,
    body: String,
}

let mut ctx = Context::new(store).with_tenant("acme");
```

## What is scoped

- **Creates** are stamped with the context's tenant, whatever the caller sent.
- **Reads** only return the tenant's rows.
- **Updates and destroys** only find the tenant's rows. Another tenant's row
  looks like it doesn't exist (`NotFound`), and an update can't move a row to
  another tenant.
- **Relationship loads, aggregates and relationship filters** read the related
  resource under the same tenant.
- **No tenant on the context** means a tenant-scoped action fails with
  `MissingTenant`, rather than running unscoped.

## How it works

The domain adds `org_id = <tenant>` to every read's filter. A data layer that
applies the filter, as every layer must, is isolated automatically.

As a safety net, the domain also checks the rows that come back. If any belongs
to another tenant, the read fails with `Error::DataLayer`. A buggy data layer
causes an error, not a leak.

## Two strategies

- **`tenant = "attr"`** — rows carry the tenant in an attribute, as above.
- **`tenant_layer`** — each tenant has its own storage (a schema or database
  per tenant). The store itself is bound to one tenant, typically one store per
  tenant behind your `Context`. Writes carry no tenant, and reads also pass it
  in `Query::tenant`.

## Reading across tenants

An admin screen may need every tenant's rows. That has to be explicit:

```rust
ctx.allow_cross_tenant();
```

- It affects **reads only**; writes still need a tenant.
- Policies **still run**, so put this behind an admin-only policy.
- The query is marked `across_tenants`, so the store and audit logs can see
  what it is.

## Typed queries

A typed query is your own code reading the store directly, so the domain can't
add the tenant filter for you. It refuses to run one over a tenant-scoped
result unless the query declares `tenant_aware`, which is your promise that it
filters by `ctx.tenant()` itself. See [Reads](reads.md).
