# Authorization

**In short:** before any action runs, the domain asks every matching policy
what it thinks. An action is forbidden unless at least one policy allows it and
none forbids it.

## A policy is one function

```rust
#[ash_domain::policy]
fn owner_writes(req: &PolicyRequest) -> Decision {
    if req.check != PolicyCheck::Operation {
        return Decision::NotApplicable;
    }
    match req.kind {
        ActionKind::Read | ActionKind::Create => Decision::Allow,
        _ => match (req.actor.and_then(|a| a.get("id")),
                    req.original().and_then(|row| row.get("owner"))) {
            (Some(a), Some(o)) if a == o => Decision::Allow,
            _ => Decision::Forbid("only the owner may change this".into()),
        },
    }
}
```

A policy gets a `PolicyRequest` and returns a `Decision`.

**What the request tells it:**
- **`check`** — the question: may this action run (`Operation`), may the
  caller see this field (`AttributeRead`), or may the caller set this field
  (`AttributeWrite`)?
- **`kind`** — the operation: `Read`, `Create`, `Update`, `Destroy` or
  `Generic`.
- **`resource`, `action`, `attribute`** — what is being touched.
- **`actor`** — who is asking: the record your auth layer put on the context.
- **`changeset`, `original()`, `query`, `record`** — the write being made, the
  stored row it changes, the query being run, or the row being read.

**What it can answer:**

| Decision | Meaning |
|---|---|
| `Allow` | yes, as far as this policy is concerned |
| `Forbid(reason)` | no — this overrides every `Allow` |
| `NotApplicable` | no opinion |
| `Error(reason)` | couldn't decide, for example an external engine was down |

## Scopes

Each policy is registered at a scope, and only consulted for targets in it:

| Scope | Applies to |
|---|---|
| `ScopedPolicy::domain` | everything |
| `ScopedPolicy::resource` | every action and field of one resource |
| `ScopedPolicy::action` | one action of one resource |
| `ScopedPolicy::attribute` | one field of one resource (attribute checks only) |

## How decisions combine

For an **operation**:

1. Any `Forbid` or `Error` among the matching policies wins. `Error` becomes
   `Error::PolicyError`, so an outage is distinguishable from a refusal.
2. Otherwise, at least one `Allow` is needed.
3. Otherwise the action is **forbidden**. With no policies at all, everything
   is forbidden.

Matching a scope is not the same as allowing. A policy that only hides a field
answers `NotApplicable` for operations, so adding it can never accidentally
open access.

For **fields**, the rule is the other way round: a field is visible and
writable unless a policy forbids it. Denying every field by default would hide
primary keys and break every read.

- A field the caller may not **see** comes back as `null`, and
  `.with_report()` lists what was hidden. On a derived struct, declare any
  field a policy may hide as an `Option`; a plain field can't hold the null,
  and the read fails with an error saying so.
- A field the caller may not **set** fails the whole write. It is never
  silently dropped.
- A field the caller may not see can't be used to probe its value: filters
  treat it as unknown, and sorting by it is refused. See
  [Reads](reads.md#filtering-and-sorting-on-hidden-fields).

`.permissive()` on the builder allows every operation no policy matches. Use it
for tests and prototypes, or when access is enforced somewhere else.

## Built-in policies

- **`Admit`** allows every operation in its scope. A domain-scoped `Admit`
  behaves like `.permissive()`, but shows up in the policy tree.
- **`Deny(reason)`** forbids everything in its scope.
- **`policy_lambda(|req| …)`** turns a closure into a policy.

## External engines

OPA, Cedar or a REST policy service is just a `Policy`. Translate the request
into the engine's input inside `authorize`, and map:

- the engine's "allow" to `Allow`;
- its "deny" to `Forbid`;
- a timeout or unreachable engine to `Error`.

The action then fails safely, never silently allowed.

## Seeing what would happen

`domain.explain_write::<R>(…)` and `explain_read::<R>(…)` (or `.explain()` on a
read) return the final decision, the policy that decided it, and every policy's
vote, without running anything. `domain.policy_tree()` prints every registered
policy grouped by scope.

## Performance note

Field checks run once per row per field, so a large read can make many policy
calls. A policy that only decides operations can say so with
`votes_on(check)` (as `Admit` does), and the domain skips it for field checks.
