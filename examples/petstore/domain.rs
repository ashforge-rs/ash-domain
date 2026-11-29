//! The Petstore domain: resources, the rules on their writes, and who may do
//! what. Nothing here knows about HTTP or SQL.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use argon2::Argon2;
use argon2::password_hash::rand_core::OsRng;
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use ash_domain::action::Changeset;
use ash_domain::{
    ActionKind, Decision, Domain, DomainBuilder, Embeddable, Error, Filter, HandlerContext,
    PolicyCheck, PolicyRequest, PolicySet, Query, Resource, Result, ScopedPolicy, Value, ValueEnum,
};
use serde::{Deserialize, Serialize};
use time::format_description::BorrowedFormatItem;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;
use time::{OffsetDateTime, UtcOffset};

use crate::outbox::Outbox;

// ── resources ────────────────────────────────────────────────────────────────

#[derive(ValueEnum, Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum PetStatus {
    #[default]
    Available,
    Pending,
    Sold,
}

#[derive(ValueEnum, Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum OrderStatus {
    #[default]
    Placed,
    Approved,
    Delivered,
}

/// Stored inside the pet's row, not in a table of its own.
#[derive(Embeddable, Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Category {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Embeddable, Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Tag {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// The API's `photoUrls` is a list of strings. A derived `Vec` field must be an
/// embedded struct (a plain `Vec` means bytes), so each URL is wrapped.
#[derive(Embeddable, Clone, Debug, Default, PartialEq)]
pub struct Photo {
    pub url: String,
}

#[derive(Resource, Default, Debug)]
#[resource(name = "pet")]
#[action(create, name = "create", validate = valid_pet)]
#[action(update, name = "update", validate = valid_pet)]
pub struct Pet {
    #[attribute(primary_key)]
    pub id: i64,
    pub name: String,
    #[attribute(embed)]
    pub category: Option<Category>,
    #[attribute(embed)]
    pub photo_urls: Vec<Photo>,
    #[attribute(embed)]
    pub tags: Vec<Tag>,
    #[attribute(enumerate, default = "available")]
    pub status: PetStatus,
}

/// An uploaded image of a pet.
#[derive(Resource, Default, Debug)]
#[resource(name = "pet_image")]
pub struct PetImage {
    #[attribute(primary_key)]
    pub id: i64,
    pub pet_id: i64,
    pub metadata: Option<String>,
    pub content: Vec<u8>,
}

#[derive(Resource, Default, Debug)]
#[resource(name = "order")]
#[action(create, name = "create", change = utc_ship_date, validate = valid_order)]
pub struct Order {
    #[attribute(primary_key)]
    pub id: i64,
    pub pet_id: i64,
    #[attribute(default = 1)]
    pub quantity: i64,
    /// RFC 3339, kept in UTC.
    pub ship_date: Option<String>,
    #[attribute(enumerate, default = "placed")]
    pub status: OrderStatus,
    #[attribute(default = false)]
    pub complete: bool,
}

#[derive(Resource, Default, Debug)]
#[resource(name = "user")]
#[action(create, name = "create", change = hash_password, validate = valid_user)]
#[action(update, name = "update", change = hash_password, validate = valid_user)]
#[action(generic, name = "login", handler = check_password)]
pub struct User {
    #[attribute(primary_key)]
    pub id: i64,
    pub username: String,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub email: Option<String>,
    /// The Argon2 hash. The policy hides it from every read, hence `Option`.
    pub password: Option<String>,
    pub phone: Option<String>,
    pub user_status: Option<i64>,
}

/// One row of the inventory report, the result of a typed query.
#[derive(Resource, Default, Debug)]
#[resource(name = "status_count", read_only)]
pub struct StatusCount {
    #[attribute(primary_key)]
    pub status: String,
    pub count: i64,
}

// ── rules on writes ──────────────────────────────────────────────────────────

/// `name` must be text that isn't blank.
fn require_text(cs: &Changeset, name: &str) -> Result<()> {
    match cs.attribute(name).and_then(Value::as_str) {
        Some(text) if !text.trim().is_empty() => Ok(()),
        _ => Err(Error::invalid_field(name, format!("`{name}` is required"))),
    }
}

// `Changeset::attribute` reads the staged value, else the stored one, so these
// rules hold for a create and for a partial update alike.

#[ash_domain::validation]
async fn valid_pet(cs: &Changeset) -> Result<()> {
    require_text(cs, "name")?;
    match cs.attribute("photo_urls") {
        Some(Value::List(_)) => Ok(()),
        _ => Err(Error::invalid_field(
            "photo_urls",
            "`photoUrls` is required",
        )),
    }
}

#[ash_domain::validation]
async fn valid_order(cs: &Changeset) -> Result<()> {
    if cs.attribute("pet_id").and_then(Value::as_int).is_none() {
        return Err(Error::invalid_field("pet_id", "`petId` is required"));
    }
    match cs.attribute("quantity").and_then(Value::as_int) {
        Some(n) if n > 0 => Ok(()),
        _ => Err(Error::invalid_field(
            "quantity",
            "`quantity` must be positive",
        )),
    }
}

#[ash_domain::validation]
async fn valid_user(cs: &Changeset) -> Result<()> {
    require_text(cs, "username")?;
    require_text(cs, "password")
}

/// The one form a `shipDate` is stored and returned in.
const SHIP_DATE: &[BorrowedFormatItem<'_>] =
    format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:6]Z");

/// Rewrite `shipDate` in UTC with microseconds. Every store then accepts the
/// same dates and returns the same text, and the text sorts by time.
#[ash_domain::change]
async fn utc_ship_date(cs: &mut Changeset) -> Result<()> {
    let Some(text) = cs.data.get("ship_date").and_then(Value::as_str) else {
        return Ok(());
    };
    let utc = OffsetDateTime::parse(text, &Rfc3339)
        .ok()
        .and_then(|date| date.checked_to_offset(UtcOffset::UTC))
        .and_then(|date| date.format(SHIP_DATE).ok())
        .ok_or_else(|| {
            Error::invalid_field("ship_date", "`shipDate` must be an RFC 3339 date-time")
        })?;
    cs.set_attribute("ship_date", utc);
    Ok(())
}

/// Replace a new password with its hash before anything else sees it. A blank
/// one is left alone, for [`valid_user`] to reject.
#[ash_domain::change]
async fn hash_password(cs: &mut Changeset) -> Result<()> {
    let Some(password) = cs.data.get("password").and_then(Value::as_str) else {
        return Ok(());
    };
    if password.trim().is_empty() {
        return Ok(());
    }
    let salt = SaltString::generate(&mut OsRng);
    let hash = Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map_err(|e| Error::invalid_field("password", e.to_string()))?
        .to_string();
    cs.set_attribute("password", hash);
    Ok(())
}

/// The `login` action. It reads the store directly, because the policy hides
/// the hash from ordinary reads.
#[ash_domain::handler]
async fn check_password(cs: &mut Changeset, ctx: &mut HandlerContext) -> Result<Value> {
    let refused = || Error::invalid("invalid username or password");
    let text = |name: &str| cs.params.get(name).and_then(Value::as_str);
    let (Some(username), Some(password)) = (text("username"), text("password")) else {
        return Err(refused());
    };
    let store = ctx
        .store()
        .ok_or_else(|| Error::Unsupported("login needs a store".into()))?;
    let query = Query::new(User::NAME)
        .filter(Filter::eq("username", username))
        .limit(1);
    let rows = store.layer().read(&query).await?;
    let hash = rows
        .first()
        .and_then(|row| row.get("password"))
        .and_then(Value::as_str)
        .ok_or_else(refused)?;
    let hash = PasswordHash::new(hash).map_err(|_| refused())?;
    Argon2::default()
        .verify_password(password.as_bytes(), &hash)
        .map_err(|_| refused())?;
    Ok(Value::from(username))
}

// ── authorization ────────────────────────────────────────────────────────────

/// Anyone may browse, place an order, sign up and log in. Everything else needs
/// the store's `api_key`, which makes the caller `staff`. No one reads a
/// password hash.
#[ash_domain::policy]
fn store_rules(req: &PolicyRequest) -> Decision {
    match req.check {
        PolicyCheck::AttributeRead
            if req.resource == User::NAME && req.attribute == Some("password") =>
        {
            Decision::Forbid("passwords are never shown".into())
        }
        PolicyCheck::Operation => {
            let open = match req.kind {
                ActionKind::Read | ActionKind::Generic => true,
                ActionKind::Create => matches!(req.resource, Order::NAME | User::NAME),
                ActionKind::Update | ActionKind::Destroy => false,
            };
            let role = req
                .actor
                .and_then(|a| a.get("role"))
                .and_then(Value::as_str);
            if open || role == Some("staff") {
                Decision::Allow
            } else {
                Decision::Forbid("this needs the store's api_key".into())
            }
        }
        _ => Decision::NotApplicable,
    }
}

// ── the domain ───────────────────────────────────────────────────────────────

/// Integer ids, as the API declares them: microseconds since the epoch, bumped
/// when two arrive in the same one. They stay within JavaScript's safe integers.
/// Run several instances and you'd want a database sequence or snowflake ids.
fn next_id(_resource: &str, _pk: &str) -> i64 {
    static LAST: AtomicI64 = AtomicI64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64);
    LAST.fetch_max(now - 1, Ordering::SeqCst);
    LAST.fetch_add(1, Ordering::SeqCst) + 1
}

/// Everything the application and its tests share: the resources, the policies
/// and the [`Outbox`] stager. The caller adds what differs, such as where ids
/// and the time come from.
///
/// With a stager registered, every create, update and destroy writes its event
/// in the same transaction, and the domain refuses to write through a store
/// without transactions.
pub fn configure(builder: DomainBuilder) -> DomainBuilder {
    let policies =
        PolicySet::new().with(ScopedPolicy::domain("store-rules", Arc::new(store_rules)));
    builder
        .register::<Pet>()
        .register::<PetImage>()
        .register::<Order>()
        .register::<User>()
        .register::<StatusCount>()
        .policies(policies)
        .event_stager(Arc::new(Outbox))
}

/// The domain as the application runs it.
pub fn build() -> Domain {
    configure(Domain::builder()).id_generator(next_id).build()
}
