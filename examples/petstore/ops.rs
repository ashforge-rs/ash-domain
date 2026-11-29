//! The 19 Petstore operations, shared by the HTTP API and the command line.
//! Each takes plain input, runs domain actions and returns the API's shapes, so
//! the two interfaces can't drift apart. The rules live in [`crate::domain`].

use std::collections::BTreeMap;
use std::sync::Arc;

use ash_domain::value::{Record, Value};
use ash_domain::{ActionInput, Context, Domain, Error, Filter, IntoRecord, Result, record};
use serde::{Deserialize, Serialize};

use crate::db::{Inventory, PetsByTags, PgStore};
use crate::domain::{
    self, Category, Order, OrderStatus, Pet, PetImage, PetStatus, Photo, Tag, User,
};

/// The largest image [`App::upload_image`] takes.
pub const MAX_IMAGE_BYTES: usize = 2 * 1024 * 1024;

/// One request, or one command: who is asking, and the store.
pub type Ctx = Context<PgStore>;

#[derive(Clone)]
pub struct App {
    pub domain: Arc<Domain>,
    pub store: PgStore,
    /// A caller who presents this key is `staff`.
    api_key: Arc<str>,
}

impl App {
    pub fn new(store: PgStore, api_key: &str) -> Self {
        Self {
            domain: Arc::new(domain::build()),
            store,
            api_key: api_key.into(),
        }
    }

    /// A context for a caller presenting `key`, if any.
    pub fn context(&self, key: Option<&str>) -> Ctx {
        let ctx = Context::new(self.store.clone());
        // A demo key check; a real service would compare in constant time and
        // keep keys hashed.
        if key == Some(&*self.api_key) {
            ctx.with_actor(record! { role: "staff" })
        } else {
            ctx
        }
    }
}

// ── the API's shapes ─────────────────────────────────────────────────────────

/// Put `value` in `record` if the caller sent it.
fn set(record: &mut Record, name: &str, value: Option<impl Into<Value>>) {
    if let Some(value) = value {
        record.insert(name, value.into());
    }
}

fn embed(value: impl IntoRecord) -> Result<Value> {
    Ok(Value::from(value.into_record()?))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct PetInput {
    pub id: Option<i64>,
    pub name: Option<String>,
    pub category: Option<Category>,
    pub photo_urls: Option<Vec<String>>,
    #[serde(default)]
    pub tags: Vec<Tag>,
    pub status: Option<PetStatus>,
}

impl PetInput {
    /// Every attribute but the id, absent ones left out.
    fn attributes(self) -> Result<Record> {
        let mut record = Record::new();
        set(&mut record, "name", self.name);
        if let Some(category) = self.category {
            record.insert("category", embed(category)?);
        }
        if let Some(urls) = self.photo_urls {
            let photos = urls
                .into_iter()
                .map(|url| embed(Photo { url }))
                .collect::<Result<Vec<_>>>()?;
            record.insert("photo_urls", Value::List(photos));
        }
        let tags = self
            .tags
            .into_iter()
            .map(embed)
            .collect::<Result<Vec<_>>>()?;
        record.insert("tags", Value::List(tags));
        set(&mut record, "status", self.status);
        Ok(record)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PetBody {
    id: i64,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    category: Option<Category>,
    photo_urls: Vec<String>,
    tags: Vec<Tag>,
    status: PetStatus,
}

impl From<Pet> for PetBody {
    fn from(pet: Pet) -> Self {
        Self {
            id: pet.id,
            name: pet.name,
            category: pet.category,
            photo_urls: pet.photo_urls.into_iter().map(|p| p.url).collect(),
            tags: pet.tags,
            status: pet.status,
        }
    }
}

#[derive(Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct OrderBody {
    pub id: Option<i64>,
    pub pet_id: Option<i64>,
    pub quantity: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ship_date: Option<String>,
    pub status: Option<OrderStatus>,
    pub complete: Option<bool>,
}

impl From<Order> for OrderBody {
    fn from(order: Order) -> Self {
        Self {
            id: Some(order.id),
            pet_id: Some(order.pet_id),
            quantity: Some(order.quantity),
            ship_date: order.ship_date,
            status: Some(order.status),
            complete: Some(order.complete),
        }
    }
}

/// A user as sent by a caller. There is no matching output field for
/// `password`.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct UserInput {
    pub id: Option<i64>,
    pub username: Option<String>,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub email: Option<String>,
    pub password: Option<String>,
    pub phone: Option<String>,
    pub user_status: Option<i64>,
}

impl UserInput {
    /// Every attribute but the id, absent ones left out.
    fn attributes(self) -> Record {
        let mut record = Record::new();
        set(&mut record, "username", self.username);
        set(&mut record, "first_name", self.first_name);
        set(&mut record, "last_name", self.last_name);
        set(&mut record, "email", self.email);
        set(&mut record, "password", self.password);
        set(&mut record, "phone", self.phone);
        set(&mut record, "user_status", self.user_status);
        record
    }

    fn new_row(self) -> Record {
        let id = self.id;
        let mut record = self.attributes();
        set(&mut record, "id", id);
        record
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UserBody {
    id: i64,
    username: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    phone: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_status: Option<i64>,
}

impl From<User> for UserBody {
    fn from(user: User) -> Self {
        Self {
            id: user.id,
            username: user.username,
            first_name: user.first_name,
            last_name: user.last_name,
            email: user.email,
            phone: user.phone,
            user_status: user.user_status,
        }
    }
}

fn not_found(what: &str) -> Error {
    Error::NotFound(what.to_string())
}

// ── pet ──────────────────────────────────────────────────────────────────────

impl App {
    pub async fn add_pet(&self, ctx: &mut Ctx, input: PetInput) -> Result<PetBody> {
        let id = input.id;
        let mut row = input.attributes()?;
        set(&mut row, "id", id);
        Ok(self.domain.create::<Pet>(ctx, row).await?.into())
    }

    /// Replace the pet: what the caller leaves out is cleared.
    pub async fn update_pet(&self, ctx: &mut Ctx, input: PetInput) -> Result<PetBody> {
        let id = input
            .id
            .ok_or_else(|| Error::invalid_field("id", "`id` is required"))?;
        let mut changes = input.attributes()?;
        for name in ["name", "category", "photo_urls"] {
            if changes.get(name).is_none() {
                changes.insert(name, Value::Null);
            }
        }
        if changes.get("status").is_none() {
            changes.insert("status", PetStatus::default());
        }
        Ok(self.domain.update::<Pet>(ctx, id, changes).await?.into())
    }

    /// Change a pet's name, status or both, leaving the rest.
    pub async fn update_pet_with_form(
        &self,
        ctx: &mut Ctx,
        id: i64,
        name: Option<String>,
        status: Option<PetStatus>,
    ) -> Result<PetBody> {
        let mut changes = Record::new();
        set(&mut changes, "name", name);
        set(&mut changes, "status", status);
        Ok(self.domain.update::<Pet>(ctx, id, changes).await?.into())
    }

    /// At most 1,000 pets.
    pub async fn find_by_status(&self, ctx: &Ctx, status: PetStatus) -> Result<Vec<PetBody>> {
        let pets = self
            .domain
            .read::<Pet>(ctx)
            .filter(Filter::eq("status", status))
            .sort_asc("id")
            .limit(1000)
            .await?;
        Ok(pets.into_iter().map(Into::into).collect())
    }

    /// Pets with any of the tags. Each value may list several, comma-separated.
    pub async fn find_by_tags(&self, ctx: &Ctx, values: &[String]) -> Result<Vec<PetBody>> {
        let tags: Vec<String> = values
            .iter()
            .flat_map(|value| value.split(','))
            .filter(|tag| !tag.is_empty())
            .map(str::to_string)
            .collect();
        if tags.is_empty() {
            return Err(Error::invalid_field("tags", "`tags` is required"));
        }
        let pets = self.domain.query(ctx, PetsByTags(tags)).await?;
        Ok(pets.into_iter().map(Into::into).collect())
    }

    pub async fn get_pet(&self, ctx: &Ctx, id: i64) -> Result<PetBody> {
        let pet = self.domain.read::<Pet>(ctx).get(id).await?;
        Ok(pet.ok_or_else(|| not_found("pet"))?.into())
    }

    pub async fn delete_pet(&self, ctx: &mut Ctx, id: i64) -> Result<()> {
        self.domain.destroy::<Pet>(ctx, id).await
    }

    /// Store an image of the pet, returning its size.
    pub async fn upload_image(
        &self,
        ctx: &mut Ctx,
        pet_id: i64,
        metadata: Option<String>,
        content: Vec<u8>,
    ) -> Result<usize> {
        self.get_pet(ctx, pet_id).await?;
        let size = content.len();
        if size == 0 {
            return Err(Error::invalid("no file was uploaded"));
        }
        if size > MAX_IMAGE_BYTES {
            return Err(Error::invalid("the file is larger than 2 MiB"));
        }
        let row = record! { pet_id: pet_id, metadata: metadata, content: content };
        self.domain.create::<PetImage>(ctx, row).await?;
        Ok(size)
    }
}

// ── store ────────────────────────────────────────────────────────────────────

impl App {
    /// How many pets have each status.
    pub async fn inventory(&self, ctx: &Ctx) -> Result<BTreeMap<String, i64>> {
        let counts = self.domain.query(ctx, Inventory).await?;
        Ok(counts.into_iter().map(|c| (c.status, c.count)).collect())
    }

    pub async fn place_order(&self, ctx: &mut Ctx, input: OrderBody) -> Result<OrderBody> {
        let mut row = Record::new();
        set(&mut row, "id", input.id);
        set(&mut row, "pet_id", input.pet_id);
        set(&mut row, "quantity", input.quantity);
        set(&mut row, "ship_date", input.ship_date);
        set(&mut row, "status", input.status);
        set(&mut row, "complete", input.complete);
        Ok(self.domain.create::<Order>(ctx, row).await?.into())
    }

    pub async fn get_order(&self, ctx: &Ctx, id: i64) -> Result<OrderBody> {
        let order = self.domain.read::<Order>(ctx).get(id).await?;
        Ok(order.ok_or_else(|| not_found("order"))?.into())
    }

    pub async fn delete_order(&self, ctx: &mut Ctx, id: i64) -> Result<()> {
        self.domain.destroy::<Order>(ctx, id).await
    }
}

// ── user ─────────────────────────────────────────────────────────────────────

impl App {
    pub async fn create_user(&self, ctx: &mut Ctx, input: UserInput) -> Result<UserBody> {
        let user = self.domain.create::<User>(ctx, input.new_row()).await?;
        Ok(user.into())
    }

    /// One transaction: every user and every event, or none.
    pub async fn create_users(
        &self,
        ctx: &mut Ctx,
        input: Vec<UserInput>,
    ) -> Result<Vec<UserBody>> {
        let rows: Vec<Record> = input.into_iter().map(UserInput::new_row).collect();
        let users = self.domain.create_many::<User>(ctx, rows).await?;
        Ok(users.into_iter().map(Into::into).collect())
    }

    /// Check the password, returning the username. No session is issued.
    pub async fn login(&self, ctx: &mut Ctx, username: &str, password: &str) -> Result<String> {
        let input = record! { username: username, password: password };
        let username = self
            .domain
            .run::<User>(ctx, "login", ActionInput::create(input))
            .await?
            .into_value()?;
        Ok(username.as_str().unwrap_or_default().to_string())
    }

    async fn find_user(&self, ctx: &Ctx, username: &str) -> Result<User> {
        self.domain
            .read::<User>(ctx)
            .filter(Filter::eq("username", username))
            .limit(1)
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| not_found("user"))
    }

    pub async fn get_user(&self, ctx: &Ctx, username: &str) -> Result<UserBody> {
        Ok(self.find_user(ctx, username).await?.into())
    }

    /// Change the fields the caller sends, leaving the rest.
    pub async fn update_user(
        &self,
        ctx: &mut Ctx,
        username: &str,
        input: UserInput,
    ) -> Result<UserBody> {
        let id = self.find_user(ctx, username).await?.id;
        let user = self
            .domain
            .update::<User>(ctx, id, input.attributes())
            .await?;
        Ok(user.into())
    }

    pub async fn delete_user(&self, ctx: &mut Ctx, username: &str) -> Result<()> {
        let id = self.find_user(ctx, username).await?.id;
        self.domain.destroy::<User>(ctx, id).await
    }
}
