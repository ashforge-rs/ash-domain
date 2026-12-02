# Resources

**In short:** a resource is a struct describing one kind of thing in your
domain. Register it with the domain, and the domain checks the whole set of
resources for mistakes before it runs anything.

## Declaring a resource

Most resources are a struct with `#[derive(Resource)]`:

```rust
#[derive(Resource, Default, Debug)]
#[resource(name = "todo", tenant = "org_id")]
#[relationship(name = "comments", has_many, destination = "comment",
               source = "id", destination_attr = "todo_id")]
#[action(update, name = "complete", change = mark_done)]
struct Todo {
    #[attribute(primary_key)]
    id: String,
    org_id: String,
    title: String,
    #[attribute(default = false)]
    done: bool,
    #[attribute(version)]
    rev: i64,
}
```

- **Each field is an attribute.** Its type comes from the Rust type.
- **The resource gets `create`, `read`, `update` and `destroy` actions** unless
  you mark it `read_only`.
- **Container attributes** add relationships, aggregates, computed fields,
  extra actions and tenancy.

You can also implement the `Resource` trait by hand. That is useful when the
data has no fixed struct (it stays a `Record`) or the declaration is generated.

## Records inside, structs outside

Inside the pipeline, data moves as `Record`s: a map from attribute name to
`Value`. That is what lets the core, data layers and extensions work with any
resource without knowing its Rust type.

Your code works with structs. `domain.create::<Todo>(…)` takes and returns a
`Todo`; the derive generates the conversions in both directions.

## Relationships, aggregates, computed fields

- **Relationships** (`has_many`, `belongs_to`, `has_one`, `many_to_many`
  through a join resource) can be loaded alongside rows, and used in filters.
- **Aggregates** (`count`, `sum`, `min`, `max`, `exists`) roll up a
  relationship per row, for example a todo's comment count.
- **Computed fields** are derived from a row by a function you write
  (`#[computed(name = "…", with = …)]`).

All three are only computed when a read asks for them. See [Reads](reads.md).

## The registry is checked up front

When the domain is built (`DomainBuilder::build`, or `try_build` to get the
error back), it checks:

- resource names are unique, and attribute and action names are unique within
  each resource;
- every relationship points at a registered resource, through attributes that
  exist on both sides (and on the join resource, for `many_to_many`);
- every aggregate uses a declared relationship, and no names collide;
- the tenant and version attributes exist (and the version is an integer);
- every policy is scoped to something that exists;
- every generic action has a handler.

A mistake here stops the program at startup, not on the first request that
happens to hit it.

## Schema export

`domain.schema()` returns the checked registry as data: every resource's
attributes and their types, relationships, aggregates, computed fields, actions,
primary key and tenancy. `to_json_schema()` renders it as a JSON Schema
document, with the parts JSON Schema has no word for (relationships, actions)
under an `x-ash` key.

Use it to generate API descriptions, admin screens, client types or docs from
the same declarations the domain runs. It describes the declared shape only. It
cannot say what a particular caller will see, because field visibility is
decided per row at read time.
