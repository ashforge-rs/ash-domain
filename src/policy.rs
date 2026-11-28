//! Authorization: the [`Policy`] trait and the [`PolicySet`] that scopes it.
//!
//! A policy runs before an action commits (and, for reads, before returned
//! fields are handed back) and decides whether the actor is allowed to proceed.
//! Authorization is first-class in Ash-style frameworks, so it is a core trait
//! here; real policy engines are extensions or consumer code.
//!
//! Operations are **default-deny**: an operation is forbidden unless some
//! matching policy affirmatively [`Allow`](Decision::Allow)s it, and any matching
//! policy may veto with [`Forbid`](Decision::Forbid). Merely matching a scope is
//! not consent — a policy with no opinion returns
//! [`NotApplicable`](Decision::NotApplicable). Opt out of default-deny explicitly
//! with [`PolicySet::permissive`]. See [`PolicySet`] for the precise combining
//! rule, including how attribute visibility differs.
//!
//! # What a policy is asked
//!
//! A [`Policy`] has one method, [`authorize`](Policy::authorize), called with a
//! [`PolicyRequest`]. Its [`check`](PolicyRequest::check) says which question
//! is being asked:
//!
//! 1. [`Operation`](PolicyCheck::Operation) — may this actor run this action at
//!    all? The request carries the operation ([`kind`](PolicyRequest::kind)),
//!    and the changeset (writes) or the prepared query (reads).
//! 2. [`AttributeRead`](PolicyCheck::AttributeRead) — may the actor *see* this
//!    attribute on a returned row? A forbidden attribute is redacted to
//!    [`Value::Null`](crate::Value) and reported back to the caller (see
//!    [`AuthorizedRead`]); the read itself still succeeds.
//! 3. [`AttributeWrite`](PolicyCheck::AttributeWrite) — may the actor *set*
//!    this attribute? A forbidden attribute fails the whole write.
//!
//! # Scoping — where a policy applies
//!
//! Policies live in a [`PolicySet`], each tagged with a [`Scope`] that says at
//! what *level* it applies: the whole domain, one resource, one action, or one
//! attribute. When the domain authorizes a target it gathers **every** policy
//! whose scope matches. For an operation the combined result is deny-overrides
//! over affirmative-allow: any [`Forbid`](Decision::Forbid) (or a
//! [`Decision::Error`] from a failed backend) wins; otherwise at least one
//! affirmative [`Allow`](Decision::Allow) is required, and policies that
//! [`abstain`](Decision::NotApplicable) neither admit nor deny. A policy
//! therefore constrains only what it opts into, and stacking a broad domain rule
//! with a narrow attribute rule composes safely.
//!
//! # External authorization engines
//!
//! OPA, Cedar, Oso or a REST/gRPC policy service is just a [`Policy`]:
//! translate the [`PolicyRequest`] into the engine's input inside
//! `authorize`. When the backend can't answer — a network failure, a timeout —
//! return [`Decision::Error`], and the domain aborts the action **fail-closed**
//! with the distinct [`Error::PolicyError`](crate::Error::PolicyError) (never a
//! silent allow, and distinguishable from a deliberate deny).
//!
//! The actor a policy inspects is an opaque [`Record`] set via
//! [`Context::set_actor`](crate::Context::set_actor). The core defines no
//! identity type, so **authentication is entirely decoupled**: an `ash-auth`
//! library verifies credentials on the consumer's terms and sets the actor
//! record; the core only routes it here. See
//! [`Context::actor`](crate::Context::actor) for the full contract.

use std::sync::Arc;

use async_trait::async_trait;

use crate::action::{ActionKind, Changeset};
use crate::query::Query;
use crate::value::Record;

/// The outcome of an authorization check — a **four-valued** answer.
///
/// A policy is consulted only for targets its [`Scope`] matches, but matching is
/// not the same as consenting: a policy may *match* a target and still have no
/// opinion about it (e.g. a field-redaction policy scoped to a whole resource
/// has nothing to say about that resource's *write* operation). The four values
/// keep those apart:
///
/// - [`Allow`](Decision::Allow) — an **affirmative** vote: this policy permits
///   the operation. Under default-deny, an operation needs at least one of these
///   to proceed. Merely matching is *not* enough.
/// - [`NotApplicable`](Decision::NotApplicable) — the policy matched but has no
///   opinion. It neither admits nor forbids; the outcome is decided by the other
///   matching policies (or, absent any affirmative vote, by the set's default).
///   This is the default a `Policy` method returns when it isn't overridden.
/// - [`Forbid`](Decision::Forbid) — a **veto**, with a reason. Any single
///   `Forbid` denies the operation regardless of affirmative votes
///   (deny-overrides).
/// - [`Error`](Decision::Error) — the policy *could not decide*, typically
///   because an external backend (OPA, Cedar, a REST/gRPC service)
///   failed or timed out. It is **fail-closed**: the domain turns it into
///   [`Error::PolicyError`](crate::Error::PolicyError) and aborts the action, so
///   a broken authorization backend never silently allows, and is
///   distinguishable from a deliberate [`Forbid`](Decision::Forbid).
///
/// The design rule this enforces: **adding a policy can never *widen* access.** A
/// policy written only to redact a field returns `NotApplicable` for operations,
/// so registering it does not accidentally admit writes on the resources it is
/// scoped to. Only an explicit `Allow` opens a gate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    /// An affirmative vote: this policy permits the operation. Under default-deny
    /// at least one affirmative `Allow` is required to proceed.
    Allow,
    /// The policy matched the target but expresses no opinion — neither admits
    /// nor forbids. The default for an un-overridden [`Policy`] method.
    NotApplicable,
    /// A veto — the operation is denied, with a reason. Overrides any affirmative
    /// vote (deny-overrides).
    Forbid(String),
    /// The policy could not reach a decision (backend error/timeout). Treated as
    /// a hard failure, never as an implicit allow.
    Error(String),
}

impl Decision {
    /// `true` only for [`Decision::Allow`] — an affirmative vote. Note that
    /// [`NotApplicable`](Decision::NotApplicable), like
    /// [`Forbid`](Decision::Forbid) and [`Error`](Decision::Error), is **not**
    /// allowing: a policy with no opinion does not admit the operation.
    pub fn is_allowed(&self) -> bool {
        matches!(self, Decision::Allow)
    }

    /// `true` for a [`Forbid`](Decision::Forbid) or [`Error`](Decision::Error) —
    /// the two verdicts that immediately stop the scan under deny-overrides.
    /// [`NotApplicable`](Decision::NotApplicable) is *not* a veto.
    pub fn is_veto(&self) -> bool {
        matches!(self, Decision::Forbid(_) | Decision::Error(_))
    }
}

/// The level at which a [`Policy`] applies within a [`PolicySet`].
///
/// Scopes are matched against a *target* (a resource + action, plus an
/// attribute when a field read is being judged). A broader scope matches every
/// target a narrower one does: [`Scope::Domain`] matches everything,
/// [`Scope::Resource`] matches every action and attribute of that resource, and
/// so on. See [`Scope::matches`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Scope {
    /// Applies to every action of every resource.
    Domain,
    /// Applies to every action (and attribute) of one resource.
    Resource(String),
    /// Applies to one named action of one resource.
    Action {
        /// The resource the action belongs to.
        resource: String,
        /// The action name.
        action: String,
    },
    /// Applies to reads of one attribute of one resource. Attribute scopes are
    /// consulted **only** for attribute checks
    /// ([`AttributeRead`](PolicyCheck::AttributeRead) / [`AttributeWrite`](PolicyCheck::AttributeWrite)),
    /// never for operation checks. The name may also be a declared aggregate or
    /// computed field, whose derived output is gated the same way.
    Attribute {
        /// The resource the attribute belongs to.
        resource: String,
        /// The attribute (or aggregate / computed field) name.
        attribute: String,
    },
}

/// The thing being authorized: which resource/action, and — for a field read —
/// which attribute. Passed to [`Scope::matches`] to select applicable policies.
#[derive(Clone, Copy, Debug)]
pub struct Target<'a> {
    /// The resource name.
    pub resource: &'a str,
    /// The action name.
    pub action: &'a str,
    /// The attribute under consideration, when judging a field read.
    pub attribute: Option<&'a str>,
}

impl Scope {
    /// The resource this scope is anchored to, or `None` for [`Scope::Domain`].
    pub fn resource(&self) -> Option<&str> {
        match self {
            Scope::Domain => None,
            Scope::Resource(r) => Some(r),
            Scope::Action { resource, .. } => Some(resource),
            Scope::Attribute { resource, .. } => Some(resource),
        }
    }

    /// Does this scope apply to `target`?
    ///
    /// `is_attribute` distinguishes the two consultation modes: an operation
    /// check (`false`) never matches an [`Scope::Attribute`], and an attribute
    /// check (`true`) matches an [`Scope::Attribute`] only when the attribute
    /// name agrees. Broader scopes match in both modes.
    pub fn matches(&self, target: &Target, is_attribute: bool) -> bool {
        match self {
            Scope::Domain => true,
            Scope::Resource(r) => r == target.resource,
            Scope::Action { resource, action } => {
                resource == target.resource && action == target.action
            }
            Scope::Attribute {
                resource,
                attribute,
            } => {
                is_attribute
                    && resource == target.resource
                    && target.attribute == Some(attribute.as_str())
            }
        }
    }
}

/// Decides whether an operation — or access to one attribute — may proceed.
///
/// A policy has **one** method, [`authorize`](Policy::authorize), called with a
/// [`PolicyRequest`] that says what is being asked: which [`check`](PolicyRequest::check)
/// (an operation, an attribute read, an attribute write), which
/// [operation](PolicyRequest::kind), on which resource and action, by which
/// actor. Return [`Decision::NotApplicable`] for anything the policy has no
/// opinion on.
///
/// ```
/// use ash_domain::{ActionKind, Decision, Policy, PolicyCheck, PolicyRequest};
///
/// /// Anyone may read and create; only the owner may update or destroy.
/// struct OwnerWrites;
///
/// #[async_trait::async_trait]
/// impl Policy for OwnerWrites {
///     async fn authorize(&self, req: &PolicyRequest<'_>) -> Decision {
///         if req.check != PolicyCheck::Operation {
///             return Decision::NotApplicable;
///         }
///         match req.kind {
///             ActionKind::Read | ActionKind::Create => Decision::Allow,
///             _ => {
///                 let actor = req.actor.and_then(|a| a.get("id"));
///                 let owner = req.original().and_then(|row| row.get("owner_id"));
///                 match (actor, owner) {
///                     (Some(a), Some(o)) if a == o => Decision::Allow,
///                     _ => Decision::Forbid("only the owner may change this".into()),
///                 }
///             }
///         }
///     }
/// }
/// ```
///
/// For a rule with no IO, [`policy_lambda`] builds a policy from a closure.
///
/// # `Allow` vs `NotApplicable`
///
/// For **operations**, the distinction is load-bearing under default-deny: to
/// admit an operation some policy must return an affirmative
/// [`Decision::Allow`]. A policy that only abstains leaves the operation
/// unadmitted — matching the scope is not consent. See [`PolicySet`] for the
/// full combining rule.
///
/// For **attribute** checks the two are equivalent: a field is readable and
/// writable unless a policy `Forbid`s it.
///
/// # External engines
///
/// OPA, Cedar, Oso or a REST/gRPC policy service plug in the same way:
/// implement `authorize` by translating the request into the engine's input,
/// and map allow → [`Allow`](Decision::Allow), deny →
/// [`Forbid`](Decision::Forbid), and unreachable / timeout / malformed response
/// → [`Decision::Error`]. The domain turns `Error` into
/// [`Error::PolicyError`](crate::Error::PolicyError) and fails closed — never a
/// silent allow, and distinguishable from a deliberate deny.
#[async_trait]
pub trait Policy: Send + Sync {
    /// Vote on `request`: [`Decision::Allow`] to affirmatively permit,
    /// [`Decision::Forbid`] to veto, [`Decision::NotApplicable`] to abstain, or
    /// [`Decision::Error`] if the decision could not be made.
    async fn authorize(&self, request: &PolicyRequest<'_>) -> Decision;

    /// Whether this policy ever votes on `check`. Defaults to `true`.
    ///
    /// Purely an optimization: attribute checks run **once per row per
    /// attribute**, so a policy that only gates operations can return `false`
    /// for [`PolicyCheck::AttributeRead`] / [`PolicyCheck::AttributeWrite`] and
    /// the domain skips it instead of awaiting a `NotApplicable` thousands of
    /// times. Returning `false` for a check the policy does vote on disables
    /// that vote.
    fn votes_on(&self, check: PolicyCheck) -> bool {
        let _ = check;
        true
    }
}

/// What a [`Policy`] is asked to authorize.
///
/// One shape for every check. Which optional fields are set depends on the
/// check and the operation:
///
/// | `check`          | `kind`              | `changeset` | `query` | `record`          | `attribute` |
/// |------------------|---------------------|-------------|---------|-------------------|-------------|
/// | `Operation`      | `Read`              | —           | ✓       | —                 | —           |
/// | `Operation`      | a write / `Generic` | ✓           | —       | the staged data   | —           |
/// | `AttributeRead`  | `Read`              | —           | —       | the returned row  | ✓           |
/// | `AttributeWrite` | a write             | ✓           | —       | the staged data   | ✓           |
#[derive(Clone, Copy, Debug)]
pub struct PolicyRequest<'a> {
    /// Which question this is.
    pub check: PolicyCheck,
    /// The operation the action performs.
    pub kind: ActionKind,
    /// The resource being acted on.
    pub resource: &'a str,
    /// The action name.
    pub action: &'a str,
    /// The attribute being read or written, for attribute checks only.
    pub attribute: Option<&'a str>,
    /// The acting principal (see [`Context::actor`](crate::Context::actor)).
    pub actor: Option<&'a Record>,
    /// The relevant record: the write's staged data, or the row whose attribute
    /// is being read.
    pub record: Option<&'a Record>,
    /// The full write, for write and generic actions — params, staged data, the
    /// [`original`](Changeset::original) row for an update or destroy, and the
    /// tenant.
    pub changeset: Option<&'a Changeset>,
    /// The prepared query, for a read operation.
    pub query: Option<&'a Query>,
}

impl<'a> PolicyRequest<'a> {
    /// The persisted row an update or destroy acts on, if there is one.
    pub fn original(&self) -> Option<&'a Record> {
        self.changeset.and_then(|cs| cs.original.as_ref())
    }

    /// The tenant the action is scoped to, if any.
    pub fn tenant(&self) -> Option<&'a crate::Value> {
        match (self.changeset, self.query) {
            (Some(cs), _) => cs.tenant.as_ref(),
            (None, Some(q)) => q.tenant.as_ref(),
            (None, None) => None,
        }
    }

    fn operation(changeset: &'a Changeset) -> Self {
        Self {
            check: PolicyCheck::Operation,
            kind: changeset.kind,
            resource: &changeset.resource,
            action: &changeset.action,
            attribute: None,
            actor: changeset.actor.as_ref(),
            record: Some(&changeset.data),
            changeset: Some(changeset),
            query: None,
        }
    }

    fn read(
        resource: &'a str,
        action: &'a str,
        query: &'a Query,
        actor: Option<&'a Record>,
    ) -> Self {
        Self {
            check: PolicyCheck::Operation,
            kind: ActionKind::Read,
            resource,
            action,
            attribute: None,
            actor,
            record: None,
            changeset: None,
            query: Some(query),
        }
    }
}

/// Which question a [`PolicyRequest`] asks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolicyCheck {
    /// May this action run at all? The operation is in
    /// [`PolicyRequest::kind`]. Default-deny: needs an affirmative
    /// [`Allow`](Decision::Allow).
    Operation,
    /// May the actor see this attribute on a returned row? A
    /// [`Forbid`](Decision::Forbid) redacts it to [`Value::Null`](crate::Value);
    /// the read still succeeds.
    AttributeRead,
    /// May the actor set this attribute in a write? Consulted for each
    /// attribute the caller supplied. A [`Forbid`](Decision::Forbid) fails the
    /// whole write — a field being set cannot be silently dropped.
    AttributeWrite,
}

/// Build a [`Policy`] from a **plain closure** over the [`PolicyRequest`], for
/// rules that need no IO. The policy analogue of
/// [`change_lambda`](crate::ActionDef::change_lambda) and friends.
///
/// Under default-deny the closure must **affirmatively** return
/// [`Decision::Allow`] to admit an operation, and should return
/// [`Decision::NotApplicable`] for every check it has no opinion on.
///
/// ```
/// use ash_domain::{policy_lambda, Decision, PolicyCheck, PolicySet, ScopedPolicy};
///
/// // Admins may do anything; everyone else is left to other policies.
/// let admins = policy_lambda(|req| match req.check {
///     PolicyCheck::Operation => {
///         let role = req.actor.and_then(|a| a.get("role")).and_then(|r| r.as_str());
///         if role == Some("admin") { Decision::Allow } else { Decision::NotApplicable }
///     }
///     _ => Decision::NotApplicable,
/// });
///
/// let policies = PolicySet::new().with(ScopedPolicy::domain("admins", admins));
/// # let _ = policies;
/// ```
pub fn policy_lambda<F>(f: F) -> Arc<dyn Policy>
where
    F: Fn(&PolicyRequest<'_>) -> Decision + Send + Sync + 'static,
{
    struct Lambda<F>(F);

    #[async_trait]
    impl<F> Policy for Lambda<F>
    where
        F: Fn(&PolicyRequest<'_>) -> Decision + Send + Sync,
    {
        async fn authorize(&self, request: &PolicyRequest<'_>) -> Decision {
            (self.0)(request)
        }
    }

    Arc::new(Lambda(f))
}

/// A [`Policy`] tagged with the [`Scope`] at which it applies. Stored in a
/// [`PolicySet`]; built with the [`Scope`] constructors on [`ScopedPolicy`].
#[derive(Clone)]
pub struct ScopedPolicy {
    /// Where this policy applies.
    pub scope: Scope,
    /// A short human name, surfaced in the [`policy_tree`](PolicySet::tree).
    pub label: String,
    /// The policy itself.
    pub policy: Arc<dyn Policy>,
}

impl ScopedPolicy {
    /// A policy applying to the whole domain.
    pub fn domain(label: impl Into<String>, policy: Arc<dyn Policy>) -> Self {
        Self {
            scope: Scope::Domain,
            label: label.into(),
            policy,
        }
    }

    /// A policy applying to every action/attribute of one resource.
    pub fn resource(
        resource: impl Into<String>,
        label: impl Into<String>,
        policy: Arc<dyn Policy>,
    ) -> Self {
        Self {
            scope: Scope::Resource(resource.into()),
            label: label.into(),
            policy,
        }
    }

    /// A policy applying to one action of one resource.
    pub fn action(
        resource: impl Into<String>,
        action: impl Into<String>,
        label: impl Into<String>,
        policy: Arc<dyn Policy>,
    ) -> Self {
        Self {
            scope: Scope::Action {
                resource: resource.into(),
                action: action.into(),
            },
            label: label.into(),
            policy,
        }
    }

    /// A policy gating reads of one attribute of one resource.
    pub fn attribute(
        resource: impl Into<String>,
        attribute: impl Into<String>,
        label: impl Into<String>,
        policy: Arc<dyn Policy>,
    ) -> Self {
        Self {
            scope: Scope::Attribute {
                resource: resource.into(),
                attribute: attribute.into(),
            },
            label: label.into(),
            policy,
        }
    }
}

/// The ordered collection of [`ScopedPolicy`]s a [`Domain`](crate::Domain)
/// enforces.
///
/// For every [`PolicyCheck`] the domain gathers the policies whose [`Scope`]
/// matches the target and combines their votes by the rules below.
///
/// # Operations: default-deny, admit-on-affirmative
///
/// An operation is **denied unless some matching policy affirmatively allows it,
/// and any matching policy may veto it.** Concretely, over the matching policies:
///
/// - any [`Forbid`](Decision::Forbid) or [`Error`](Decision::Error) → denied /
///   fail-closed (deny-overrides);
/// - else at least one affirmative [`Allow`](Decision::Allow) → allowed;
/// - else (only [`NotApplicable`](Decision::NotApplicable) votes, or nothing
///   matched) → the set's default: **deny**, unless the set is
///   [`permissive`](PolicySet::permissive).
///
/// The consequence to internalize: **matching a scope is not consent.** A policy
/// registered only to redact a field abstains (`NotApplicable`) on operations,
/// so it never widens the operation gate for the resource it is scoped to —
/// adding a policy can only *narrow* access, never open it. To *admit* an
/// operation, register a policy that returns an affirmative `Allow` (see
/// [`Admit`], or write one). An empty set denies everything;
/// [`PolicySet::permissive`] is the explicit escape for tests, prototypes, or a
/// domain gated outside `ash-domain`.
///
/// # Attribute visibility: visible-unless-forbidden
///
/// Field reads follow a **different** rule, stated here so it is never implicit:
/// once an operation is authorized, every attribute of the returned rows is
/// *visible unless a matching policy forbids it*. `Allow` and `NotApplicable`
/// both leave a field visible; only [`Forbid`](Decision::Forbid) redacts it (to
/// [`Value::Null`](crate::Value)), and a [`Decision::Error`] during a field check
/// still fails the whole read closed. Field redaction is opt-in per field
/// (register a [`Scope::Attribute`] policy — or a broader domain/resource policy
/// that votes on [`PolicyCheck::AttributeRead`]).
/// Default-denying every un-policied field would redact primary keys and break
/// every read, so the operation gate is the fail-closed line and field policies
/// narrow within it.
#[derive(Clone, Default)]
pub struct PolicySet {
    policies: Vec<ScopedPolicy>,
    /// When `true`, an operation target matched by no policy is allowed instead
    /// of denied. Set only by [`PolicySet::permissive`] /
    /// [`PolicySet::allow_unmatched`].
    permissive: bool,
}

impl PolicySet {
    /// An empty, **default-deny** set: every operation is forbidden until a
    /// matching policy allows it. See the [type docs](PolicySet) for the exact
    /// rule (and for how attribute visibility differs).
    pub fn new() -> Self {
        Self::default()
    }

    /// A set that **allows operations no policy matches** — the explicit
    /// "stated otherwise" escape from default-deny, for tests, prototypes, or a
    /// domain gated outside `ash-domain`. Registered policies still apply
    /// deny-overrides on the targets they match.
    pub fn permissive() -> Self {
        Self {
            policies: Vec::new(),
            permissive: true,
        }
    }

    /// Switch this set to allow unmatched operation targets (builder form of
    /// [`permissive`](PolicySet::permissive)).
    #[must_use]
    pub fn allow_unmatched(mut self) -> Self {
        self.permissive = true;
        self
    }

    /// Whether unmatched operation targets are allowed (`true`) or denied (the
    /// default, `false`).
    pub fn is_permissive(&self) -> bool {
        self.permissive
    }

    /// Add a scoped policy (builder style).
    pub fn with(mut self, policy: ScopedPolicy) -> Self {
        self.policies.push(policy);
        self
    }

    /// Add a scoped policy in place.
    pub fn push(&mut self, policy: ScopedPolicy) {
        self.policies.push(policy);
    }

    /// Every scoped policy in registration order.
    pub fn policies(&self) -> &[ScopedPolicy] {
        &self.policies
    }

    /// Combine the operation votes of every policy matching `request`
    /// (attribute scopes excluded):
    ///
    /// 1. Any [`Forbid`](Decision::Forbid) or [`Error`](Decision::Error) wins
    ///    immediately — deny-overrides, fail-closed.
    /// 2. Otherwise at least one affirmative [`Allow`](Decision::Allow) admits.
    /// 3. Otherwise the set's default decides: `Forbid` under default-deny,
    ///    `Allow` under [`permissive`](PolicySet::permissive).
    async fn authorize_operation(&self, request: &PolicyRequest<'_>) -> Decision {
        self.explain_operation(request).await.decision
    }

    /// Evaluate an operation exactly as [`authorize_operation`](Self::authorize_operation)
    /// does, recording every matching policy's vote and which one decided.
    async fn explain_operation(&self, request: &PolicyRequest<'_>) -> Explanation {
        let target = Target {
            resource: request.resource,
            action: request.action,
            attribute: None,
        };
        let mut votes = Vec::new();
        let mut affirmed: Option<String> = None;
        for scoped in &self.policies {
            if !scoped.scope.matches(&target, false)
                || !scoped.policy.votes_on(PolicyCheck::Operation)
            {
                continue;
            }
            let decision = scoped.policy.authorize(request).await;
            votes.push(PolicyVote {
                label: scoped.label.clone(),
                decision: decision.clone(),
            });
            match decision {
                // Deny-overrides: the first veto decides, and is the decider.
                Decision::Forbid(_) | Decision::Error(_) => {
                    return Explanation {
                        decision,
                        deciding_policy: Some(scoped.label.clone()),
                        votes,
                    };
                }
                // Remember the first affirmative vote as the would-be decider.
                Decision::Allow => {
                    if affirmed.is_none() {
                        affirmed = Some(scoped.label.clone());
                    }
                }
                Decision::NotApplicable => {}
            }
        }
        let decision = if affirmed.is_some() || self.permissive {
            Decision::Allow
        } else if votes.is_empty() {
            Decision::Forbid(format!(
                "no policy authorizes action `{}` on `{}` (default-deny; register a policy \
                 or use PolicySet::permissive)",
                request.action, request.resource
            ))
        } else {
            Decision::Forbid(format!(
                "no policy affirmatively allows action `{}` on `{}` (default-deny; matching \
                 policies abstained — add an affirmative Allow, e.g. an Admit policy)",
                request.action, request.resource
            ))
        };
        Explanation {
            decision,
            deciding_policy: affirmed,
            votes,
        }
    }

    /// Dry-run a write's operation gate. See [`Domain::explain_write`](crate::Domain::explain_write).
    pub(crate) async fn explain_write(&self, changeset: &Changeset) -> Explanation {
        self.explain_operation(&PolicyRequest::operation(changeset))
            .await
    }

    /// Dry-run a read's operation gate. See [`Domain::explain_read`](crate::Domain::explain_read).
    pub(crate) async fn explain_read(
        &self,
        resource: &str,
        action: &str,
        query: &Query,
        actor: Option<&Record>,
    ) -> Explanation {
        self.explain_operation(&PolicyRequest::read(resource, action, query, actor))
            .await
    }

    /// Authorize a write or generic action from its `changeset`.
    pub(crate) async fn authorize_write(&self, changeset: &Changeset) -> Decision {
        self.authorize_operation(&PolicyRequest::operation(changeset))
            .await
    }

    /// Authorize a read action from its prepared `query`.
    pub(crate) async fn authorize_read(
        &self,
        resource: &str,
        action: &str,
        query: &Query,
        actor: Option<&Record>,
    ) -> Decision {
        self.authorize_operation(&PolicyRequest::read(resource, action, query, actor))
            .await
    }

    /// Run an attribute check over every matching domain / resource / attribute
    /// policy (action scopes gate operations only). **Allowed unless
    /// forbidden**: the first [`Forbid`](Decision::Forbid) or
    /// [`Error`](Decision::Error) is returned; otherwise `Allow`.
    async fn authorize_attribute(&self, request: &PolicyRequest<'_>) -> Decision {
        let target = Target {
            resource: request.resource,
            action: request.action,
            attribute: request.attribute,
        };
        for scoped in &self.policies {
            if matches!(scoped.scope, Scope::Action { .. })
                || !scoped.policy.votes_on(request.check)
                || !scoped.scope.matches(&target, true)
            {
                continue;
            }
            let decision = scoped.policy.authorize(request).await;
            if decision.is_veto() {
                return decision;
            }
        }
        Decision::Allow
    }

    /// Judge whether `attribute` of a returned `record` is visible. A
    /// [`Forbid`](Decision::Forbid) means the domain redacts it.
    pub(crate) async fn authorize_attribute_read(
        &self,
        resource: &str,
        action: &str,
        attribute: &str,
        record: &Record,
        actor: Option<&Record>,
    ) -> Decision {
        self.authorize_attribute(&PolicyRequest {
            check: PolicyCheck::AttributeRead,
            kind: ActionKind::Read,
            resource,
            action,
            attribute: Some(attribute),
            actor,
            record: Some(record),
            changeset: None,
            query: None,
        })
        .await
    }

    /// Judge whether `attribute` may be set in the write described by
    /// `changeset`. A [`Forbid`](Decision::Forbid) fails the whole write.
    pub(crate) async fn authorize_attribute_write(
        &self,
        attribute: &str,
        changeset: &Changeset,
    ) -> Decision {
        self.authorize_attribute(&PolicyRequest {
            check: PolicyCheck::AttributeWrite,
            attribute: Some(attribute),
            ..PolicyRequest::operation(changeset)
        })
        .await
    }

    /// `true` if any policy could veto a field write, so the domain must run the
    /// supplied fields through the attribute-write check.
    pub(crate) fn has_attribute_write_policies(&self) -> bool {
        self.has_attribute_votes(PolicyCheck::AttributeWrite)
    }

    /// `true` if any policy could redact a field, so the domain must walk
    /// returned rows through the attribute-read check (one call per row per
    /// attribute — worth skipping for the operation-only case).
    pub(crate) fn has_attribute_policies(&self) -> bool {
        self.has_attribute_votes(PolicyCheck::AttributeRead)
    }

    fn has_attribute_votes(&self, check: PolicyCheck) -> bool {
        self.policies
            .iter()
            .any(|p| !matches!(p.scope, Scope::Action { .. }) && p.policy.votes_on(check))
    }

    /// Build a [`PolicyNode`] tree describing every registered policy grouped by
    /// where it applies — domain at the root, resources beneath, then actions
    /// and attributes. Pure introspection for docs, admin UIs, and debugging.
    pub fn tree(&self) -> PolicyNode {
        let mut root = PolicyNode::new(PolicyLevel::Domain, "domain");

        // Domain-scoped policies attach to the root.
        for p in self.policies.iter().filter(|p| p.scope == Scope::Domain) {
            root.policies.push(p.label.clone());
        }

        // Group everything else by resource.
        let mut resources: Vec<String> = self
            .policies
            .iter()
            .filter_map(|p| p.scope.resource().map(str::to_string))
            .collect();
        resources.sort();
        resources.dedup();

        for resource in resources {
            let mut rnode = PolicyNode::new(PolicyLevel::Resource, &resource);
            for p in &self.policies {
                match &p.scope {
                    Scope::Resource(r) if *r == resource => {
                        rnode.policies.push(p.label.clone());
                    }
                    Scope::Action {
                        resource: r,
                        action,
                    } if *r == resource => {
                        rnode
                            .child_mut(PolicyLevel::Action, action)
                            .policies
                            .push(p.label.clone());
                    }
                    Scope::Attribute {
                        resource: r,
                        attribute,
                    } if *r == resource => {
                        rnode
                            .child_mut(PolicyLevel::Attribute, attribute)
                            .policies
                            .push(p.label.clone());
                    }
                    _ => {}
                }
            }
            root.children.push(rnode);
        }
        root
    }
}

/// The level of a node in a [`PolicyNode`] tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolicyLevel {
    /// The domain root.
    Domain,
    /// A resource.
    Resource,
    /// An action of a resource.
    Action,
    /// An attribute of a resource.
    Attribute,
}

impl PolicyLevel {
    fn tag(self) -> &'static str {
        match self {
            PolicyLevel::Domain => "domain",
            PolicyLevel::Resource => "resource",
            PolicyLevel::Action => "action",
            PolicyLevel::Attribute => "attribute",
        }
    }
}

/// One node of the policy tree produced by [`PolicySet::tree`]: a level, the
/// name at that level, the labels of policies applied directly there, and any
/// child nodes.
#[derive(Clone, Debug)]
pub struct PolicyNode {
    /// This node's level.
    pub level: PolicyLevel,
    /// The name at this level (`"domain"`, a resource, action, or attribute).
    pub name: String,
    /// Labels of the policies attached directly at this node.
    pub policies: Vec<String>,
    /// Nested nodes (a resource's actions/attributes).
    pub children: Vec<PolicyNode>,
}

impl PolicyNode {
    fn new(level: PolicyLevel, name: impl Into<String>) -> Self {
        Self {
            level,
            name: name.into(),
            policies: Vec::new(),
            children: Vec::new(),
        }
    }

    /// Get-or-create the child of `level`/`name` under this node.
    fn child_mut(&mut self, level: PolicyLevel, name: &str) -> &mut PolicyNode {
        if let Some(idx) = self
            .children
            .iter()
            .position(|c| c.level == level && c.name == name)
        {
            &mut self.children[idx]
        } else {
            self.children.push(PolicyNode::new(level, name));
            self.children.last_mut().unwrap()
        }
    }

    /// Render the subtree as an indented, human-readable outline.
    pub fn render(&self) -> String {
        let mut out = String::new();
        self.render_into(&mut out, 0);
        out
    }

    fn render_into(&self, out: &mut String, depth: usize) {
        let indent = "  ".repeat(depth);
        let policies = if self.policies.is_empty() {
            String::new()
        } else {
            format!(" [{}]", self.policies.join(", "))
        };
        out.push_str(&format!(
            "{indent}{}: {}{}\n",
            self.level.tag(),
            self.name,
            policies
        ));
        for child in &self.children {
            child.render_into(out, depth + 1);
        }
    }
}

/// The report a read returns alongside its rows: which attributes were redacted
/// to [`Value::Null`](crate::Value) by an [attribute-read](PolicyCheck::AttributeRead)
/// denial, and why. The rows themselves already have the offending fields
/// nulled; this tells the caller *what* was hidden so it can present it
/// differently (drop the field, mask it, surface a notice) per its own rules.
#[derive(Clone, Debug, Default)]
pub struct ReadReport {
    /// One entry per (row index, attribute) that was redacted.
    pub redactions: Vec<Redaction>,
    /// Rows that matched the caller's filter but were **withheld**, because the
    /// match depended on a field hidden from the caller on that row. Returning
    /// them would reveal the hidden value (a `salary > 100` filter that returns
    /// a row says what its salary is), so the domain treats the hidden field as
    /// unknown — as SQL treats a null — and leaves the row out.
    pub withheld: usize,
    /// Where the next window of the read would start, in sort order — the last
    /// row the layer returned, withheld or not. Internal: it may point at a
    /// withheld row, so it is never handed to the caller.
    pub(crate) resume: Option<crate::query::Cursor>,
}

impl ReadReport {
    /// `true` if nothing was redacted.
    pub fn is_clean(&self) -> bool {
        self.redactions.is_empty()
    }

    /// The distinct attribute names that were redacted anywhere in the result.
    pub fn redacted_attributes(&self) -> Vec<&str> {
        let mut names: Vec<&str> = self
            .redactions
            .iter()
            .map(|r| r.attribute.as_str())
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }
}

/// The result of a **dry-run** authorization: what the policy set *would* decide,
/// which policy decided it, and how each matching policy voted — produced by
/// [`Domain::explain_write`](crate::Domain::explain_write) /
/// [`Domain::explain_read`](crate::Domain::explain_read) without running the action.
///
/// It is purely diagnostic: no data layer, extension, or event is touched
/// producing it, so it is safe to call for a "would this be allowed / why?"
/// answer ahead of (or instead of) the real request. The `decision` is
/// fail-closed identical to what the live gate would return.
#[derive(Clone, Debug)]
pub struct Explanation {
    /// The decision the live gate would reach for this target.
    pub decision: Decision,
    /// The label of the policy that *decided* the outcome — the first vetoing
    /// policy under deny-overrides, or the first affirmative `Allow`. `None` when
    /// no single policy decided: a permissive-default allow, or a default-deny
    /// with no affirmative vote.
    pub deciding_policy: Option<String>,
    /// Every matching policy's individual vote, in evaluation order. On a veto the
    /// scan stops, so the last entry is the deciding veto.
    pub votes: Vec<PolicyVote>,
}

impl Explanation {
    /// Whether the dry-run decision is an affirmative allow.
    pub fn is_allowed(&self) -> bool {
        self.decision.is_allowed()
    }
}

/// One matching policy's vote in an [`Explanation`]: its label and the
/// [`Decision`] it returned.
#[derive(Clone, Debug)]
pub struct PolicyVote {
    /// The policy's label (as registered in the [`ScopedPolicy`]).
    pub label: String,
    /// The decision it cast for this target.
    pub decision: Decision,
}

/// A single attribute redacted from a single returned row.
#[derive(Clone, Debug)]
pub struct Redaction {
    /// Index of the row in the returned slice.
    pub row: usize,
    /// The attribute that was nulled.
    pub attribute: String,
    /// The policy's reason.
    pub reason: String,
}

/// Rows plus the [`ReadReport`] describing any field redactions applied to them.
/// Returned by the domain's authorized-read entry points.
#[derive(Clone, Debug)]
pub struct AuthorizedRead<T> {
    /// The returned rows, with forbidden attributes already nulled.
    pub rows: Vec<T>,
    /// What was redacted and why.
    pub report: ReadReport,
}

/// One row (or none) plus the [`ReadReport`] — the single-row analogue of
/// [`AuthorizedRead`], returned by the report-carrying `get` terminals of the
/// [`ReadRequest`](crate::read::ReadRequest) builder.
#[derive(Clone, Debug)]
pub struct AuthorizedOne<T> {
    /// The row, if the primary key matched — forbidden attributes already
    /// nulled.
    pub row: Option<T>,
    /// What was redacted and why.
    pub report: ReadReport,
}

/// A [`Policy`] that forbids everything it is scoped to, with a fixed reason.
///
/// It vetoes operations, attribute reads **and** attribute writes, so scope it
/// narrowly: an [`Scope::Action`] to disable an operation, or a
/// [`Scope::Attribute`] to hide *and* freeze a field. To do only one of those,
/// write a policy that checks [`PolicyRequest::check`].
pub struct Deny(pub String);

#[async_trait]
impl Policy for Deny {
    async fn authorize(&self, _request: &PolicyRequest<'_>) -> Decision {
        Decision::Forbid(self.0.clone())
    }
}

/// A [`Policy`] that **affirmatively admits** every operation it is scoped to,
/// and has no opinion on attributes.
///
/// The recommended shape under default-deny is one or more narrow `Admit`s plus
/// [`Deny`] or custom policies that narrow within them:
///
/// ```
/// # use std::sync::Arc;
/// # use ash_domain::{Admit, Deny, PolicySet, ScopedPolicy};
/// let policies = PolicySet::new()
///     // Admit reads and writes of `todo` in the first place…
///     .with(ScopedPolicy::resource("todo", "admit-todo", Arc::new(Admit)))
///     // …then hide one field within that.
///     .with(ScopedPolicy::attribute("todo", "secret", "hide-secret", Arc::new(Deny("hidden".into()))));
/// # let _ = policies;
/// ```
///
/// A domain-scoped `Admit` opens every operation, like
/// [`PolicySet::permissive`], but shows up in the [policy tree](PolicySet::tree).
pub struct Admit;

#[async_trait]
impl Policy for Admit {
    async fn authorize(&self, _request: &PolicyRequest<'_>) -> Decision {
        Decision::Allow
    }
    fn votes_on(&self, check: PolicyCheck) -> bool {
        check == PolicyCheck::Operation
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::action::ActionKind;
    use crate::value::Value;

    /// A policy that votes a fixed [`Decision`] on every question asked of it.
    /// Every combination of votes below is built from these, so the tests
    /// exercise the *combination rule* rather than any one policy's judgement.
    struct Vote(Decision);
    impl Vote {
        fn arc(decision: &Decision) -> Arc<dyn Policy> {
            Arc::new(Vote(decision.clone()))
        }
    }
    #[async_trait]
    impl Policy for Vote {
        async fn authorize(&self, _request: &PolicyRequest<'_>) -> Decision {
            self.0.clone()
        }
    }

    /// The whole vote space, once. Every test below enumerates over this rather
    /// than sampling it — with four decisions and up to three policies the space
    /// is 84 cases, so exhausting it is cheaper than a random search and proves
    /// more.
    fn votes() -> Vec<Decision> {
        vec![
            Decision::Allow,
            Decision::Forbid("no".into()),
            Decision::Error("backend down".into()),
            Decision::NotApplicable,
        ]
    }

    /// Every combination of up to `max` votes, including the empty set.
    fn combinations(max: usize) -> Vec<Vec<Decision>> {
        let mut out = vec![Vec::new()];
        let mut frontier = vec![Vec::new()];
        for _ in 0..max {
            let mut next = Vec::new();
            for prefix in &frontier {
                for vote in votes() {
                    let mut combo = prefix.clone();
                    combo.push(vote);
                    next.push(combo);
                }
            }
            out.extend(next.clone());
            frontier = next;
        }
        out
    }

    fn set(votes: &[Decision], permissive: bool) -> PolicySet {
        let mut policies = if permissive {
            PolicySet::permissive()
        } else {
            PolicySet::new()
        };
        for (i, vote) in votes.iter().enumerate() {
            policies.push(ScopedPolicy::resource(
                "note",
                format!("vote-{i}"),
                Vote::arc(vote),
            ));
        }
        policies
    }

    fn changeset() -> Changeset {
        Changeset::new("note", "create", ActionKind::Create, Record::new())
    }

    fn is_allow(d: &Decision) -> bool {
        matches!(d, Decision::Allow)
    }

    #[tokio::test]
    async fn an_operation_is_allowed_only_by_an_affirmative_allow() {
        // The load-bearing invariant, over the whole vote space: under
        // default-deny, an operation is permitted if and only if some policy
        // said Allow and none vetoed. No combination of abstentions admits.
        for combo in combinations(3) {
            let decision = set(&combo, false).authorize_write(&changeset()).await;
            let vetoed = combo.iter().any(Decision::is_veto);
            let affirmed = combo.iter().any(is_allow);
            assert_eq!(
                is_allow(&decision),
                affirmed && !vetoed,
                "votes {combo:?} resolved to {decision:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_veto_beats_any_number_of_allows() {
        for combo in combinations(3) {
            if !combo.iter().any(Decision::is_veto) {
                continue;
            }
            for permissive in [false, true] {
                let decision = set(&combo, permissive).authorize_write(&changeset()).await;
                assert!(
                    !is_allow(&decision),
                    "votes {combo:?} (permissive={permissive}) resolved to {decision:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_backend_error_stays_an_error_and_is_never_downgraded() {
        // A policy backend that failed must not be reported as a deliberate
        // Forbid: the domain maps the two to distinct errors, and conflating
        // them would hide an outage behind an authorization decision.
        for combo in combinations(3) {
            let first_veto = combo.iter().find(|d| d.is_veto());
            let Some(Decision::Error(_)) = first_veto else {
                continue;
            };
            let decision = set(&combo, false).authorize_write(&changeset()).await;
            assert!(
                matches!(decision, Decision::Error(_)),
                "votes {combo:?} resolved to {decision:?}"
            );
        }
    }

    #[tokio::test]
    async fn the_first_veto_in_registration_order_wins() {
        let combo = vec![
            Decision::Allow,
            Decision::Forbid("first".into()),
            Decision::Error("second".into()),
        ];
        let decision = set(&combo, false).authorize_write(&changeset()).await;
        let Decision::Forbid(reason) = decision else {
            panic!("expected the earlier Forbid to win, got {decision:?}");
        };
        assert_eq!(reason, "first");
    }

    #[tokio::test]
    async fn an_empty_set_denies_and_a_permissive_set_allows() {
        assert!(!is_allow(
            &PolicySet::new().authorize_write(&changeset()).await
        ));
        assert!(is_allow(
            &PolicySet::permissive().authorize_write(&changeset()).await
        ));
    }

    #[tokio::test]
    async fn abstention_alone_never_admits_even_when_policies_matched() {
        // "Matching is not consent": a broadly-scoped policy that exists for
        // field redaction must not admit operations by being present.
        let combo = vec![Decision::NotApplicable, Decision::NotApplicable];
        let decision = set(&combo, false).authorize_write(&changeset()).await;
        let Decision::Forbid(reason) = decision else {
            panic!("expected default-deny, got {decision:?}");
        };
        assert!(reason.contains("abstained"), "{reason}");
    }

    #[tokio::test]
    async fn reads_resolve_by_the_same_rule_as_writes() {
        for combo in combinations(2) {
            let policies = set(&combo, false);
            let write = policies.authorize_write(&changeset()).await;
            let read = policies
                .authorize_read("note", "create", &Query::new("note"), None)
                .await;
            assert_eq!(
                is_allow(&write),
                is_allow(&read),
                "votes {combo:?}: write {write:?} vs read {read:?}"
            );
        }
    }

    #[tokio::test]
    async fn an_attribute_is_visible_unless_a_policy_vetoes_it() {
        // The field rule is the inverse of the operation rule, on purpose:
        // default-denying every field would null primary keys. Only a veto acts.
        let record = Record::from_iter([("title", Value::from("hi"))]);
        for combo in combinations(3) {
            let decision = set(&combo, false)
                .authorize_attribute_read("note", "read", "title", &record, None)
                .await;
            let vetoed = combo.iter().any(Decision::is_veto);
            assert_eq!(
                is_allow(&decision),
                !vetoed,
                "votes {combo:?} resolved to {decision:?}"
            );
        }
    }

    #[tokio::test]
    async fn an_attribute_write_is_permitted_unless_a_policy_vetoes_it() {
        let cs = changeset();
        for combo in combinations(3) {
            let decision = set(&combo, false)
                .authorize_attribute_write("title", &cs)
                .await;
            let vetoed = combo.iter().any(Decision::is_veto);
            assert_eq!(
                is_allow(&decision),
                !vetoed,
                "votes {combo:?} resolved to {decision:?}"
            );
        }
    }

    #[tokio::test]
    async fn an_action_scope_gates_operations_but_never_fields() {
        // An action-scoped policy is consulted for the operation and skipped for
        // attribute visibility — otherwise "you may not destroy" would silently
        // become "you may not see".
        let policies = PolicySet::permissive().with(ScopedPolicy::action(
            "note",
            "read",
            "action-veto",
            Vote::arc(&Decision::Forbid("no".into())),
        ));
        let record = Record::from_iter([("title", Value::from("hi"))]);

        let operation = policies
            .authorize_read("note", "read", &Query::new("note"), None)
            .await;
        assert!(!is_allow(&operation), "the operation is gated");

        let field = policies
            .authorize_attribute_read("note", "read", "title", &record, None)
            .await;
        assert!(is_allow(&field), "the field is not");
    }

    #[tokio::test]
    async fn a_scope_only_matches_its_own_target() {
        let policies = PolicySet::new().with(ScopedPolicy::resource(
            "other",
            "admit-other",
            Arc::new(Admit),
        ));
        // An Admit scoped to another resource must not open this one.
        let decision = policies.authorize_write(&changeset()).await;
        assert!(!is_allow(&decision), "got {decision:?}");
    }
}
