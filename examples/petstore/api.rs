//! The HTTP surface: the 19 operations of <https://petstore3.swagger.io/>,
//! served under `/api/v3`. Handlers only translate between HTTP and
//! [`crate::ops`].

use std::collections::BTreeMap;

use ash_domain::Error;
use axum::body::Bytes;
use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::domain::PetStatus;
use crate::ops::{self, App, OrderBody, PetBody, PetInput, UserBody, UserInput};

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

/// One context per request, with the actor set from the `api_key` header.
struct Ctx(ops::Ctx);

impl FromRequestParts<App> for Ctx {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, app: &App) -> Result<Self, Self::Rejection> {
        let key = parts.headers.get("api_key").and_then(|v| v.to_str().ok());
        Ok(Self(app.context(key)))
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

// ── pet ──────────────────────────────────────────────────────────────────────

async fn add_pet(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Json(input): Json<PetInput>,
) -> ApiResult<PetBody> {
    Ok(Json(app.add_pet(&mut ctx, input).await?))
}

async fn update_pet(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Json(input): Json<PetInput>,
) -> ApiResult<PetBody> {
    Ok(Json(app.update_pet(&mut ctx, input).await?))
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
    Ok(Json(app.find_by_status(&ctx, param.status).await?))
}

/// Accepts `?tags=a&tags=b` and `?tags=a,b`.
async fn find_by_tags(
    State(app): State<App>,
    Ctx(ctx): Ctx,
    Query(params): Query<Vec<(String, String)>>,
) -> ApiResult<Vec<PetBody>> {
    let tags: Vec<String> = params
        .into_iter()
        .filter_map(|(name, value)| (name == "tags").then_some(value))
        .collect();
    Ok(Json(app.find_by_tags(&ctx, &tags).await?))
}

async fn get_pet(State(app): State<App>, Ctx(ctx): Ctx, Path(id): Path<i64>) -> ApiResult<PetBody> {
    Ok(Json(app.get_pet(&ctx, id).await?))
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
    let pet = app
        .update_pet_with_form(&mut ctx, id, form.name, form.status)
        .await?;
    Ok(Json(pet))
}

async fn delete_pet(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Path(id): Path<i64>,
) -> ApiResult<ApiResponse> {
    app.delete_pet(&mut ctx, id).await?;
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
    let size = app
        .upload_image(&mut ctx, pet_id, param.additional_metadata, content.into())
        .await?;
    Ok(ApiResponse::ok(format!("uploaded {size} bytes")))
}

// ── store ────────────────────────────────────────────────────────────────────

async fn inventory(State(app): State<App>, Ctx(ctx): Ctx) -> ApiResult<BTreeMap<String, i64>> {
    Ok(Json(app.inventory(&ctx).await?))
}

async fn place_order(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Json(input): Json<OrderBody>,
) -> ApiResult<OrderBody> {
    Ok(Json(app.place_order(&mut ctx, input).await?))
}

async fn get_order(
    State(app): State<App>,
    Ctx(ctx): Ctx,
    Path(id): Path<i64>,
) -> ApiResult<OrderBody> {
    Ok(Json(app.get_order(&ctx, id).await?))
}

async fn delete_order(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Path(id): Path<i64>,
) -> ApiResult<ApiResponse> {
    app.delete_order(&mut ctx, id).await?;
    Ok(ApiResponse::ok("order deleted"))
}

// ── user ─────────────────────────────────────────────────────────────────────

async fn create_user(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Json(input): Json<UserInput>,
) -> ApiResult<UserBody> {
    Ok(Json(app.create_user(&mut ctx, input).await?))
}

async fn create_users(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Json(input): Json<Vec<UserInput>>,
) -> ApiResult<Vec<UserBody>> {
    Ok(Json(app.create_users(&mut ctx, input).await?))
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
    let username = app
        .login(&mut ctx, &credentials.username, &credentials.password)
        .await?;
    Ok(Json(format!("logged in as {username}")))
}

/// There are no sessions, so there is nothing to end.
async fn logout() -> Json<ApiResponse> {
    ApiResponse::ok("logged out")
}

async fn get_user(
    State(app): State<App>,
    Ctx(ctx): Ctx,
    Path(username): Path<String>,
) -> ApiResult<UserBody> {
    Ok(Json(app.get_user(&ctx, &username).await?))
}

async fn update_user(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Path(username): Path<String>,
    Json(input): Json<UserInput>,
) -> ApiResult<UserBody> {
    Ok(Json(app.update_user(&mut ctx, &username, input).await?))
}

async fn delete_user(
    State(app): State<App>,
    Ctx(mut ctx): Ctx,
    Path(username): Path<String>,
) -> ApiResult<ApiResponse> {
    app.delete_user(&mut ctx, &username).await?;
    Ok(ApiResponse::ok("user deleted"))
}
