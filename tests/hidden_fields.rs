//! A caller can't learn a field hidden from them by filtering or sorting on it.
#![cfg(feature = "derive")]

use std::sync::Arc;

use ash_domain::datalayer::memory::InMemoryDataLayer;
use ash_domain::{
    Admit, Context, Decision, Deny, Domain, Error, Filter, PolicyCheck, PolicyRequest, PolicySet,
    Query, Resource, Result, ScopedPolicy, Value, filter, record,
};

#[derive(Resource, Default, Debug)]
#[resource(name = "team")]
#[relationship(
    name = "members",
    has_many,
    destination = "emp",
    source = "id",
    destination_attr = "team_id"
)]
struct Team {
    #[attribute(primary_key)]
    id: String,
}

#[derive(Resource, Default, Debug)]
#[resource(name = "emp")]
#[action(read, name = "well_paid", prepare = only_well_paid)]
struct Emp {
    #[attribute(primary_key)]
    id: String,
    team_id: String,
    name: String,
    salary: Option<i64>,
}

/// Trusted code: a preparation may filter on a field the caller can't see.
#[ash_domain::preparation]
async fn only_well_paid(q: &mut Query) -> Result<()> {
    q.add_filter(Filter::gt("salary", 100));
    Ok(())
}

/// Salaries on team t1 are visible to admins only; t2's are public.
#[ash_domain::policy]
fn hide_salary(req: &PolicyRequest) -> Decision {
    let admin = req.actor.and_then(|a| a.get("role")) == Some(&Value::from("admin"));
    let t1 = req.record.and_then(|r| r.get("team_id")) == Some(&Value::from("t1"));
    match req.check {
        PolicyCheck::AttributeRead if t1 && !admin => Decision::Forbid("salary is private".into()),
        _ => Decision::NotApplicable,
    }
}

fn policies() -> PolicySet {
    PolicySet::new()
        .with(ScopedPolicy::domain("admit", Arc::new(Admit)))
        .with(ScopedPolicy::attribute(
            "emp",
            "salary",
            "hide",
            Arc::new(hide_salary),
        ))
}

async fn seeded(policies: PolicySet) -> (Domain, Arc<InMemoryDataLayer>) {
    let d = Domain::builder()
        .register::<Team>()
        .register::<Emp>()
        .policies(policies)
        .build();
    let layer = Arc::new(InMemoryDataLayer::new());
    let mut admin = Context::new(layer.clone()).with_actor(record! { role: "admin" });
    for team in ["t1", "t2"] {
        d.create::<Team>(&mut admin, record! { id: team })
            .await
            .unwrap();
    }
    for (id, team, name, salary) in [
        ("e1", "t1", "ada", 250),
        ("e2", "t2", "bo", 50),
        ("e3", "t2", "cy", 75),
    ] {
        d.create::<Emp>(
            &mut admin,
            record! { id: id, team_id: team, name: name, salary: salary },
        )
        .await
        .unwrap();
    }
    (d, layer)
}

fn user(layer: &Arc<InMemoryDataLayer>) -> Context<Arc<InMemoryDataLayer>> {
    Context::new(layer.clone()).with_actor(record! { role: "user" })
}

#[tokio::test]
async fn filtering_on_a_hidden_field_returns_nothing_it_would_reveal() {
    let (d, layer) = seeded(policies()).await;
    let user = user(&layer);

    // Without the fix this returned ada, revealing her salary is over 100.
    let rich: Vec<Emp> = d
        .read::<Emp>(&user)
        .filter(filter!(Emp: salary > Some(100)))
        .await
        .unwrap();
    assert!(rich.is_empty(), "{rich:?}");

    // The negation reveals nothing about ada either; bo and cy's salaries are
    // visible, so they are returned as usual.
    let not_rich: Vec<Emp> = d
        .read::<Emp>(&user)
        .filter(filter!(Emp: !(salary > Some(100))))
        .sort_asc("id")
        .await
        .unwrap();
    let names: Vec<_> = not_rich.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, ["bo", "cy"]);

    // A filter that holds whatever the hidden value is reveals nothing, so the
    // row is returned.
    let any: Vec<Emp> = d
        .read::<Emp>(&user)
        .filter(filter!(Emp: salary > Some(100) || name == "ada"))
        .await
        .unwrap();
    assert_eq!(any.len(), 1);

    // The report says rows were withheld, without saying which.
    let report = d
        .read::<Emp>(&user)
        .filter(filter!(Emp: salary > Some(100)))
        .with_report()
        .await
        .unwrap();
    assert_eq!(report.report.withheld, 1);

    // Filters on visible fields are unaffected, and so is an admin.
    let named: Vec<Emp> = d
        .read::<Emp>(&user)
        .filter(filter!(Emp: name == "ada"))
        .await
        .unwrap();
    assert_eq!(named.len(), 1);
    let admin = Context::new(layer.clone()).with_actor(record! { role: "admin" });
    let rich: Vec<Emp> = d
        .read::<Emp>(&admin)
        .filter(filter!(Emp: salary > Some(100)))
        .await
        .unwrap();
    assert_eq!(rich.len(), 1);
}

#[tokio::test]
async fn sorting_by_a_hidden_field_is_refused() {
    let (d, layer) = seeded(policies()).await;
    let err = d
        .read::<Emp>(&user(&layer))
        .sort_desc("salary")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Forbidden(_)), "{err:?}");
}

#[tokio::test]
async fn a_preparation_may_still_filter_on_a_hidden_field() {
    let (d, layer) = seeded(policies()).await;
    let rows: Vec<Emp> = d
        .read::<Emp>(&user(&layer))
        .action("well_paid")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].salary, None); // still hidden
}

#[tokio::test]
async fn a_page_fills_past_withheld_rows() {
    let (d, layer) = seeded(policies()).await;
    let user = user(&layer);
    // salary > 60 matches e1 (hidden from this caller, so withheld) and e3.
    // A one-row page skips e1 internally and returns e3, and the cursor points
    // at e3, never at the withheld row.
    let page = d
        .read::<Emp>(&user)
        .filter(filter!(Emp: salary > Some(60)))
        .sort_asc("id")
        .limit(1)
        .page()
        .await
        .unwrap();
    let ids: Vec<_> = page.rows().iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["e3"]);
    let next = d
        .read::<Emp>(&user)
        .filter(filter!(Emp: salary > Some(60)))
        .sort_asc("id")
        .limit(1)
        .after(page.cursor().cloned().expect("the window was full"))
        .page()
        .await
        .unwrap();
    assert!(next.rows().is_empty());
    assert!(next.cursor().is_none());
}

#[tokio::test]
async fn a_relationship_filter_obeys_the_related_resource_s_policies() {
    // Field rules apply through the relationship: which teams have a
    // well-paid member is not revealed.
    let (d, layer) = seeded(policies()).await;
    let teams: Vec<Team> = d
        .read::<Team>(&user(&layer))
        .filter(Filter::related("members", filter!(Emp: salary > Some(100))))
        .await
        .unwrap();
    assert!(teams.is_empty(), "{teams:?}");

    // And a caller who may not read the related resource at all can't filter
    // through it.
    let closed = PolicySet::new()
        .with(ScopedPolicy::resource(
            "team",
            "admit-teams",
            Arc::new(Admit),
        ))
        .with(ScopedPolicy::resource(
            "emp",
            "no-emps",
            Arc::new(Deny("private".into())),
        ));
    let (d, layer) = seeded_closed(closed).await;
    let err = d
        .read::<Team>(&user(&layer))
        .filter(Filter::related("members", filter!(Emp: name == "ada")))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Forbidden(_)), "{err:?}");
}

/// Seed through a permissive domain, then return a domain with `policies` over
/// the same store.
async fn seeded_closed(policies: PolicySet) -> (Domain, Arc<InMemoryDataLayer>) {
    let (_, layer) = seeded(PolicySet::permissive()).await;
    let d = Domain::builder()
        .register::<Team>()
        .register::<Emp>()
        .policies(policies)
        .build();
    (d, layer)
}
