# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed (breaking)

- `ActionKind::Write` is replaced by `Create`, `Update` and `Destroy`, and
  `ActionDef::write` by `ActionDef::create` / `update` / `destroy`. An action now
  performs only the operation it declares: input of the wrong shape (for example
  `ActionInput::destroy` sent to a create action) is rejected with
  `Error::Invalid`. `Changeset::kind` and `DomainEvent::kind` report the precise
  operation. The schema export's action `kind` is now `"create"` / `"update"` /
  `"destroy"` instead of `"write"`.

  **Migration:** replace `ActionDef::write("create")` with
  `ActionDef::create("create")`, and likewise for update and destroy actions.
  Code matching `ActionKind::Write` can use `kind.is_write()`.

- `Policy` has a single method, `authorize(&self, &PolicyRequest) -> Decision`,
  in place of `authorize`, `authorize_read`, `authorize_attribute_read` and
  `authorize_attribute_write`. `PolicyRequest::check` (`Operation`,
  `AttributeRead`, `AttributeWrite`) says which question is asked, and the new
  `PolicyRequest::kind` gives the operation. The request also carries the full
  `changeset`, so a policy can see the persisted row of an update or destroy
  (`req.original()`) and the tenant (`req.tenant()`).
- `PolicyClient` and `ClientPolicy` are removed: an external engine (OPA,
  Cedar, a REST service) now implements `Policy` directly. `AllowAll` is removed
  in favour of the identical `Admit`. `Policy::redacts()` is replaced by
  `Policy::votes_on(check)`, which also lets a policy skip attribute-write
  checks. `PolicyCheck::Write` / `Read` are merged into `PolicyCheck::Operation`.
- `PolicySet::authorize_*` and `PolicySet::explain_*` are no longer public; use
  `Domain::explain_write` / `explain_read` for dry runs.

  **Migration:** move each old method's body into one `authorize`, branching on
  `req.check` (and `req.kind` to tell reads from writes), and return
  `Decision::NotApplicable` for the checks it used to leave at the default. A
  `PolicyClient` impl becomes a `Policy` impl with the same body; drop the
  `ClientPolicy::new` wrapper.

### Security

- Fixed an authorization bypass: because write actions did not declare their
  operation, a policy admitting only a create action also let a caller update or
  destroy any row by sending update- or destroy-shaped input to that action.

## [0.1.1] — 2026-11-14

### Changed

- `ash-domain-macros` 0.1.1 builds on `syn` 3.
- Dependency updates: `futures` 0.3.34, `proc-macro2` 1.0.107, `thiserror` 2.0.21,
  `tokio` 1.54.1.

### Security

- Locked `tokio` 1.54.1 (RUSTSEC-2026-0386) and `event-listener` 5.4.2
  (RUSTSEC-2026-0221); replaced the yanked `chacha20` 0.10.1 with 0.10.2.

## [0.1.0] — 2026-10-03

First release.
