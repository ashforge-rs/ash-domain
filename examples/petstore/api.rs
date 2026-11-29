//! The HTTP surface: the 19 operations of <https://petstore3.swagger.io/>,
//! served under `/api/v3`. Handlers translate JSON to domain actions and back;
//! the rules live in [`crate::domain`].

use std::collections::BTreeMap;
use std::sync::Arc;

use ash_domain::value::{Record, Value};
use ash_domain::{ActionInput, Context, Domain, Error, Filter, IntoRecord, record};
use axum::body::Bytes;
use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::db::{Inventory, PetsByTags, PgStore};
use crate::domain::{Category, Order, OrderStatus, Pet, PetImage, PetStatus, Photo, Tag, User};

#[derive(Clone)]
pub struct App {
    pub domain: Arc<Domain>,
    pub store: PgStore,
    /// Sent as the `api_key` header, it makes the caller `staff`.
    pub api_key: Arc<str>,
}

pub fn router(app: App) -> Router {
    let api = Router::new()
        .route("/pet", post(add_pet).put(update_pet))
        .route("/pet/findByStatus", get(find_by_status))
        .route("/pet/findByTags", get(find_by_tags))
        .route(
            "/pet/{pet_id}",
            get(get_pet).post(update_pet_with_form).delete(delete_pet),
        )
        .route("/pet/{pet_id}/uploadImage", post(upload_image))
        .route("/store/inventory", get(inventory))
        .route("/store/order", post(place_order))
        .route(
            "/store/order/{order_id}",
            get(get_order).delete(delete_order),
        )
        .route("/user", post(create_user))
        .route("/user/createWithList", post(create_users))
        .route("/user/login", get(login))
        .route("/user/logout", get(logout))
        .route(
            "/user/{username}",
            get(get_user).put(update_user).delete(delete_user),
        );
    Router::new().nest("/api/v3", api).with_state(app)
}

// ── the request context and errors ───────────────────────────────────────────

/// One [`Context`] per request, with the actor set from the `api_key` header.
struct Ctx(Context<PgStore>);

impl FromRequestParts<App> for Ctx {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, app: &App) -> Result<Self, Self::Rejection> {
        let mut ctx = Context::new(app.store.clone());
        // A demo key check; a real service would compare in constant time and
        // keep keys hashed.
        let key = parts.headers.get("api_key").and_then(|v| v.to_str().ok());
        if key == Some(&*app.api_key) {
            ctx = ctx.with_actor(record! { role: "staff" });
        }
        Ok(Self(ctx))
    }
}

struct ApiError(Error);

impl From<Error> for ApiError {
    fn from(e: Error) -> Self {
        Self(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            Error::NotFound(_) => StatusCode::NOT_FOUND,
            Error::Forbidden(_) => StatusCode::FORBIDDEN,
            Error::Invalid { .. } => StatusCode::UNPROCESSABLE_ENTITY,
            Error::Conflict { .. } => StatusCode::CONFLICT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        // A server fault may name tables or hosts: log it, don't send it.
        let message = if status == StatusCode::INTERNAL_SERVER_ERROR {
            eprintln!("error: {:?}", self.0);
            "internal error".to_string()
        } else {
            self.0.to_string()
        };
        (status, Json(ApiResponse::new(status, "error", message))).into_response()
    }
}

type ApiResult<T> = Result<Json<T>, ApiError>;

/// The API's `ApiResponse` schema.
#[derive(Serialize)]
struct ApiResponse {
    code: u16,
    r#type: &'static str,
    message: String,
}

impl ApiResponse {
    fn new(status: StatusCode, r#type: &'static str, message: impl Into<String>) -> Self {
        Self {
            code: status.as_u16(),
            r#type,
            message: message.into(),
        }
    }

    fn ok(message: impl Into<String>) -> Json<Self> {
        Json(Self::new(StatusCode::OK, "success", message))
    }
}

fn not_found(what: &str) -> ApiError {
    ApiError(Error::NotFound(what.to_string()))
}

// ── JSON shapes ──────────────────────────────────────────────────────────────

/// Put `value` in `record` if the caller sent it.
fn set(record: &mut Record, name: &str, value: Option<impl Into<Value>>) {
    if let Some(value) = value {
        record.insert(name, value.into());
    }
}

fn embed(value: impl IntoRecord) -> Result<Value, Error> {
    Ok(Value::from(value.into_record()?))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PetInput {
    id: Option<i64>,
    name: Option<String>,
    category: Option<Category>,
    photo_urls: Option<Vec<String>>,
    #[serde(default)]
    tags: Vec<Tag>,
    status: Option<PetStatus>,
}

impl PetInput {
    /// Every attribute but the id, absent ones left out.
    fn attributes(self) -> Result<Record, Error> {
        let mut record = Record::new();
        set(&mut record, "name", self.name);
        if let Some(category) = self.category {
            record.insert("category", embed(category)?);
        }
        if let Some(urls) = self.photo_urls {
            let photos = urls
                .into_iter()
                .map(|url| embed(Photo { url }))
                .collect::<Result<Vec<_>, _>>()?;
            record.insert("photo_urls", Value::List(photos));
        }
        let tags = self
            .tags
            .into_iter()
            .map(embed)
            .collect::<Result<Vec<_>, _>>()?;
        record.insert("tags", Value::List(tags));
        set(&mut record, "status", self.status);
        Ok(record)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PetBody {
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

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderBody {
    id: Option<i64>,
    pet_id: Option<i64>,
    quantity: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ship_date: Option<String>,
    status: Option<OrderStatus>,
    complete: Option<bool>,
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
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UserInput {
    id: Option<i64>,
    username: Option<String>,
    first_name: Option<String>,
    last_name: Option<String>,
    email: Option<String>,
    password: Option<String>,
    phone: Option<String>,
    user_status: Option<i64>,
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
struct UserBody {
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

// ── pet ──────────────────────────────────────────────────────────────────────

async fn add_pet(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Json(input): Json<PetInput>,
) -> ApiResult<PetBody> {
    let id = input.id;
    let mut row = input.attributes()?;
    set(&mut row, "id", id);
    let pet = app.domain.create::<Pet>(&mut ctx, row).await?;
    Ok(Json(pet.into()))
}

/// `PUT` replaces the pet: what the caller leaves out is cleared.
async fn update_pet(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Json(input): Json<PetInput>,
) -> ApiResult<PetBody> {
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
    let pet = app.domain.update::<Pet>(&mut ctx, id, changes).await?;
    Ok(Json(pet.into()))
}

#[derive(Deserialize)]
struct StatusParam {
    status: PetStatus,
}

async fn find_by_status(
    State(app): State<App>,
    Ctx(ctx): Ctx,
    Query(param): Query<StatusParam>,
) -> ApiResult<Vec<PetBody>> {
    let pets = app
        .domain
        .read::<Pet>(&ctx)
        .filter(Filter::eq("status", param.status))
        .sort_asc("id")
        .limit(1000)
        .await?;
    Ok(Json(pets.into_iter().map(Into::into).collect()))
}

/// Accepts `?tags=a&tags=b` and `?tags=a,b`.
async fn find_by_tags(
    State(app): State<App>,
    Ctx(ctx): Ctx,
    Query(params): Query<Vec<(String, String)>>,
) -> ApiResult<Vec<PetBody>> {
    let tags: Vec<String> = params
        .iter()
        .filter(|(name, _)| name == "tags")
        .flat_map(|(_, value)| value.split(','))
        .map(str::to_string)
        .collect();
    if tags.is_empty() {
        return Err(Error::invalid_field("tags", "`tags` is required").into());
    }
    let pets = app.domain.query(&ctx, PetsByTags(tags)).await?;
    Ok(Json(pets.into_iter().map(Into::into).collect()))
}

async fn find_pet(app: &App, ctx: &Context<PgStore>, id: i64) -> Result<Pet, ApiError> {
    app.domain
        .read::<Pet>(ctx)
        .get(id)
        .await?
        .ok_or_else(|| not_found("pet not found"))
}

async fn get_pet(State(app): State<App>, Ctx(ctx): Ctx, Path(id): Path<i64>) -> ApiResult<PetBody> {
    Ok(Json(find_pet(&app, &ctx, id).await?.into()))
}

#[derive(Deserialize)]
struct PetForm {
    name: Option<String>,
    status: Option<PetStatus>,
}

async fn update_pet_with_form(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Path(id): Path<i64>,
    Query(form): Query<PetForm>,
) -> ApiResult<PetBody> {
    let mut changes = Record::new();
    set(&mut changes, "name", form.name);
    set(&mut changes, "status", form.status);
    let pet = app.domain.update::<Pet>(&mut ctx, id, changes).await?;
    Ok(Json(pet.into()))
}

async fn delete_pet(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Path(id): Path<i64>,
) -> ApiResult<ApiResponse> {
    app.domain.destroy::<Pet>(&mut ctx, id).await?;
    Ok(ApiResponse::ok("pet deleted"))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImageParam {
    additional_metadata: Option<String>,
}

async fn upload_image(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Path(pet_id): Path<i64>,
    Query(param): Query<ImageParam>,
    content: Bytes,
) -> ApiResult<ApiResponse> {
    find_pet(&app, &ctx, pet_id).await?;
    if content.is_empty() {
        return Err(Error::invalid("no file was uploaded").into());
    }
    let size = content.len();
    let row = record! {
        pet_id: pet_id,
        metadata: param.additional_metadata,
        content: content,
    };
    app.domain.create::<PetImage>(&mut ctx, row).await?;
    Ok(ApiResponse::ok(format!("uploaded {size} bytes")))
}

// ── store ────────────────────────────────────────────────────────────────────

async fn inventory(State(app): State<App>, Ctx(ctx): Ctx) -> ApiResult<BTreeMap<String, i64>> {
    let counts = app.domain.query(&ctx, Inventory).await?;
    Ok(Json(
        counts.into_iter().map(|c| (c.status, c.count)).collect(),
    ))
}

async fn place_order(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Json(input): Json<OrderBody>,
) -> ApiResult<OrderBody> {
    let mut row = Record::new();
    set(&mut row, "id", input.id);
    set(&mut row, "pet_id", input.pet_id);
    set(&mut row, "quantity", input.quantity);
    set(&mut row, "ship_date", input.ship_date);
    set(&mut row, "status", input.status);
    set(&mut row, "complete", input.complete);
    let order = app.domain.create::<Order>(&mut ctx, row).await?;
    Ok(Json(order.into()))
}

async fn get_order(
    State(app): State<App>,
    Ctx(ctx): Ctx,
    Path(id): Path<i64>,
) -> ApiResult<OrderBody> {
    let order = app
        .domain
        .read::<Order>(&ctx)
        .get(id)
        .await?
        .ok_or_else(|| not_found("order not found"))?;
    Ok(Json(order.into()))
}

async fn delete_order(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Path(id): Path<i64>,
) -> ApiResult<ApiResponse> {
    app.domain.destroy::<Order>(&mut ctx, id).await?;
    Ok(ApiResponse::ok("order deleted"))
}

// ── user ─────────────────────────────────────────────────────────────────────

async fn create_user(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Json(input): Json<UserInput>,
) -> ApiResult<UserBody> {
    let user = app.domain.create::<User>(&mut ctx, input.new_row()).await?;
    Ok(Json(user.into()))
}

/// One transaction: every user and every event, or none.
async fn create_users(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Json(input): Json<Vec<UserInput>>,
) -> ApiResult<Vec<UserBody>> {
    let rows: Vec<Record> = input.into_iter().map(UserInput::new_row).collect();
    let users = app.domain.create_many::<User>(&mut ctx, rows).await?;
    Ok(Json(users.into_iter().map(Into::into).collect()))
}

#[derive(Deserialize)]
struct Credentials {
    username: String,
    password: String,
}

/// Checks the password. No session is issued: the `api_key` header is the only
/// credential this example accepts on later requests.
async fn login(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Query(credentials): Query<Credentials>,
) -> ApiResult<String> {
    let input = record! {
        username: credentials.username,
        password: credentials.password,
    };
    let username = app
        .domain
        .run::<User>(&mut ctx, "login", ActionInput::create(input))
        .await?
        .into_value()?;
    Ok(Json(format!(
        "logged in as {}",
        username.as_str().unwrap_or_default()
    )))
}

/// There are no sessions, so there is nothing to end.
async fn logout() -> Json<ApiResponse> {
    ApiResponse::ok("logged out")
}

async fn find_user(app: &App, ctx: &Context<PgStore>, username: &str) -> Result<User, ApiError> {
    app.domain
        .read::<User>(ctx)
        .filter(Filter::eq("username", username))
        .limit(1)
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| not_found("user not found"))
}

async fn get_user(
    State(app): State<App>,
    Ctx(ctx): Ctx,
    Path(username): Path<String>,
) -> ApiResult<UserBody> {
    Ok(Json(find_user(&app, &ctx, &username).await?.into()))
}

async fn update_user(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Path(username): Path<String>,
    Json(input): Json<UserInput>,
) -> ApiResult<UserBody> {
    let id = find_user(&app, &ctx, &username).await?.id;
    let user = app
        .domain
        .update::<User>(&mut ctx, id, input.attributes())
        .await?;
    Ok(Json(user.into()))
}

async fn delete_user(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Path(username): Path<String>,
) -> ApiResult<ApiResponse> {
    let id = find_user(&app, &ctx, &username).await?.id;
    app.domain.destroy::<User>(&mut ctx, id).await?;
    Ok(ApiResponse::ok("user deleted"))
}
