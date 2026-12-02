//! The command line: the same 19 operations as the HTTP API, run against the
//! database directly. Commands only translate between arguments and
//! [`crate::ops`].
//!
//! Results print as the API's JSON, so they pipe into tools such as `jq`.
//! Passwords are read from standard input, which keeps them out of the shell
//! history and the process list.

use std::io::Read;
use std::path::{Path, PathBuf};

use ash_domain::value::{FromValue, Value};
use ash_domain::{Error, Result};
use clap::{Args, Parser, Subcommand};
use serde::Serialize;

use crate::db::StoreKind;
use crate::domain::{Category, OrderStatus, PetStatus, Tag};
use crate::ops::{App, Ctx, MAX_IMAGE_BYTES, OrderBody, PetInput, UserInput};

/// The Petstore, over HTTP or from the command line.
#[derive(Parser)]
#[command(name = "petstore")]
pub struct Cli {
    /// The database to use: postgres or sqlite.
    #[arg(
        long,
        global = true,
        env = "PETSTORE_STORE",
        default_value = "postgres"
    )]
    pub store: StoreKind,

    /// Its URL [default: the compose.yaml PostgreSQL, or sqlite:petstore.db]
    #[arg(long, global = true, env = "DATABASE_URL", hide_env_values = true)]
    pub database_url: Option<String>,

    /// Makes you staff, like the HTTP `api_key` header.
    #[arg(long, global = true, value_name = "KEY")]
    pub api_key: Option<String>,

    /// Without a command, the HTTP API is served.
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Subcommand)]
pub enum Command {
    /// Serve the HTTP API.
    Serve {
        /// Where to listen [default: $PETSTORE_ADDR or 127.0.0.1:8080]
        #[arg(long)]
        address: Option<String>,
    },
    #[command(flatten)]
    Run(Operation),
}

/// A command that does one thing and exits.
#[derive(Subcommand)]
pub enum Operation {
    /// Pets.
    #[command(subcommand)]
    Pet(PetCommand),
    /// Orders and the inventory.
    #[command(subcommand)]
    Store(StoreCommand),
    /// Users.
    #[command(subcommand)]
    User(UserCommand),
}

// ── pet ──────────────────────────────────────────────────────────────────────

#[derive(Args)]
pub struct PetFields {
    /// The pet's name.
    #[arg(long)]
    name: Option<String>,
    /// `NAME` or `ID:NAME`.
    #[arg(long, value_parser = labelled)]
    category: Option<Label>,
    /// Repeat for several.
    #[arg(long = "photo-url", value_name = "URL")]
    photo_urls: Vec<String>,
    /// `NAME` or `ID:NAME`. Repeat for several.
    #[arg(long = "tag", value_parser = labelled)]
    tags: Vec<Label>,
    /// available, pending or sold.
    #[arg(long, value_parser = parsed::<PetStatus>)]
    status: Option<PetStatus>,
}

impl PetFields {
    fn input(self, id: Option<i64>) -> PetInput {
        PetInput {
            id,
            name: self.name,
            category: self.category.map(|Label { id, name }| Category {
                id,
                name: Some(name),
            }),
            photo_urls: Some(self.photo_urls),
            tags: self
                .tags
                .into_iter()
                .map(|Label { id, name }| Tag {
                    id,
                    name: Some(name),
                })
                .collect(),
            status: self.status,
        }
    }
}

#[derive(Subcommand)]
pub enum PetCommand {
    /// Add a pet (needs the key).
    Add {
        /// Generated when left out.
        #[arg(long)]
        id: Option<i64>,
        #[command(flatten)]
        fields: PetFields,
    },
    /// Replace a pet; what you leave out is cleared (needs the key).
    Update {
        id: i64,
        #[command(flatten)]
        fields: PetFields,
    },
    /// Change a pet's name or status only (needs the key).
    Set {
        id: i64,
        #[arg(long)]
        name: Option<String>,
        #[arg(long, value_parser = parsed::<PetStatus>)]
        status: Option<PetStatus>,
    },
    /// Pets with a status: available, pending or sold.
    FindByStatus {
        #[arg(value_parser = parsed::<PetStatus>)]
        status: PetStatus,
    },
    /// Pets with any of these tags.
    FindByTags {
        #[arg(required = true)]
        tags: Vec<String>,
    },
    /// Show one pet.
    Get { id: i64 },
    /// Delete a pet (needs the key).
    Delete { id: i64 },
    /// Store an image of a pet (needs the key).
    UploadImage {
        id: i64,
        /// The image, or `-` for standard input. At most 2 MiB.
        file: PathBuf,
        #[arg(long)]
        metadata: Option<String>,
    },
}

// ── store ────────────────────────────────────────────────────────────────────

#[derive(Subcommand)]
pub enum StoreCommand {
    /// How many pets have each status.
    Inventory,
    /// Place an order for a pet.
    Order {
        pet_id: i64,
        /// Generated when left out.
        #[arg(long)]
        id: Option<i64>,
        #[arg(long)]
        quantity: Option<i64>,
        /// RFC 3339, such as 2026-12-01T10:00:00Z.
        #[arg(long)]
        ship_date: Option<String>,
        /// placed, approved or delivered.
        #[arg(long, value_parser = parsed::<OrderStatus>)]
        status: Option<OrderStatus>,
        #[arg(long)]
        complete: bool,
    },
    /// Show one order.
    GetOrder { id: i64 },
    /// Delete an order (needs the key).
    DeleteOrder { id: i64 },
}

// ── user ─────────────────────────────────────────────────────────────────────

#[derive(Args)]
pub struct UserFields {
    #[arg(long)]
    first_name: Option<String>,
    #[arg(long)]
    last_name: Option<String>,
    #[arg(long)]
    email: Option<String>,
    #[arg(long)]
    phone: Option<String>,
    #[arg(long)]
    user_status: Option<i64>,
    /// Read the password from standard input.
    #[arg(long)]
    password_stdin: bool,
}

impl UserFields {
    fn input(self, username: Option<String>, stdin: &mut dyn Read) -> Result<UserInput> {
        let password = self
            .password_stdin
            .then(|| read_password(stdin))
            .transpose()?;
        Ok(UserInput {
            id: None,
            username,
            first_name: self.first_name,
            last_name: self.last_name,
            email: self.email,
            password,
            phone: self.phone,
            user_status: self.user_status,
        })
    }
}

#[derive(Subcommand)]
pub enum UserCommand {
    /// Sign up. Needs `--password-stdin`.
    Create {
        username: String,
        /// Generated when left out.
        #[arg(long)]
        id: Option<i64>,
        #[command(flatten)]
        fields: UserFields,
    },
    /// Create every user in a JSON array, or none of them.
    CreateWithList {
        /// The array, as the API takes it, or `-` for standard input.
        file: PathBuf,
    },
    /// Check a password, read from standard input.
    Login { username: String },
    /// There are no sessions, so this only says goodbye.
    Logout,
    /// Show one user.
    Get { username: String },
    /// Change the fields you give (needs the key).
    Update {
        username: String,
        #[arg(long)]
        new_username: Option<String>,
        #[command(flatten)]
        fields: UserFields,
    },
    /// Delete a user (needs the key).
    Delete { username: String },
}

// ── parsing values ───────────────────────────────────────────────────────────

/// A category or tag given on the command line.
#[derive(Clone, Debug, PartialEq)]
struct Label {
    id: Option<i64>,
    name: String,
}

/// `ID:NAME`, or just `NAME`, which may itself contain colons.
fn labelled(text: &str) -> std::result::Result<Label, String> {
    let (id, name) = match text.split_once(':') {
        Some((id, name)) => match id.parse() {
            Ok(id) => (Some(id), name),
            Err(_) => (None, text),
        },
        None => (None, text),
    };
    Ok(Label {
        id,
        name: name.to_string(),
    })
}

/// A domain enum, by the string it is stored as.
fn parsed<T: FromValue>(text: &str) -> std::result::Result<T, String> {
    T::from_value(&Value::from(text)).map_err(|e| match e {
        Error::Serialization(message) => message,
        other => other.to_string(),
    })
}

// ── input and output ─────────────────────────────────────────────────────────

/// Read `path`, or standard input for `-`, but no more than `limit` bytes plus
/// one, which is enough to tell that it is too long.
fn read_input(path: &Path, stdin: &mut dyn Read, limit: usize) -> Result<Vec<u8>> {
    let failed = |e: std::io::Error| Error::invalid(format!("cannot read {path:?}: {e}"));
    let limit = limit as u64 + 1;
    let mut content = Vec::new();
    if path == Path::new("-") {
        stdin
            .take(limit)
            .read_to_end(&mut content)
            .map_err(failed)?;
    } else {
        std::fs::File::open(path)
            .map_err(failed)?
            .take(limit)
            .read_to_end(&mut content)
            .map_err(failed)?;
    }
    Ok(content)
}

/// All of standard input, without the newline a shell usually adds.
fn read_password(stdin: &mut dyn Read) -> Result<String> {
    let mut password = String::new();
    stdin
        .take(4096)
        .read_to_string(&mut password)
        .map_err(|e| Error::invalid(format!("cannot read the password: {e}")))?;
    Ok(password.trim_end_matches(['\r', '\n']).to_string())
}

fn json(value: impl Serialize) -> Result<String> {
    serde_json::to_string_pretty(&value).map_err(|e| Error::Serialization(e.to_string()))
}

// ── running a command ────────────────────────────────────────────────────────

/// Run one operation as the caller of `ctx`, returning what to print.
pub async fn run(
    app: &App,
    mut ctx: Ctx,
    operation: Operation,
    stdin: &mut dyn Read,
) -> Result<String> {
    let ctx = &mut ctx;
    match operation {
        Operation::Pet(command) => match command {
            PetCommand::Add { id, fields } => json(app.add_pet(ctx, fields.input(id)).await?),
            PetCommand::Update { id, fields } => {
                json(app.update_pet(ctx, fields.input(Some(id))).await?)
            }
            PetCommand::Set { id, name, status } => {
                json(app.update_pet_with_form(ctx, id, name, status).await?)
            }
            PetCommand::FindByStatus { status } => json(app.find_by_status(ctx, status).await?),
            PetCommand::FindByTags { tags } => json(app.find_by_tags(ctx, &tags).await?),
            PetCommand::Get { id } => json(app.get_pet(ctx, id).await?),
            PetCommand::Delete { id } => {
                app.delete_pet(ctx, id).await?;
                Ok("pet deleted".into())
            }
            PetCommand::UploadImage { id, file, metadata } => {
                let content = read_input(&file, stdin, MAX_IMAGE_BYTES)?;
                let size = app.upload_image(ctx, id, metadata, content).await?;
                Ok(format!("uploaded {size} bytes"))
            }
        },
        Operation::Store(command) => match command {
            StoreCommand::Inventory => json(app.inventory(ctx).await?),
            StoreCommand::Order {
                pet_id,
                id,
                quantity,
                ship_date,
                status,
                complete,
            } => {
                let order = OrderBody {
                    id,
                    pet_id: Some(pet_id),
                    quantity,
                    ship_date,
                    status,
                    complete: complete.then_some(true),
                };
                json(app.place_order(ctx, order).await?)
            }
            StoreCommand::GetOrder { id } => json(app.get_order(ctx, id).await?),
            StoreCommand::DeleteOrder { id } => {
                app.delete_order(ctx, id).await?;
                Ok("order deleted".into())
            }
        },
        Operation::User(command) => match command {
            UserCommand::Create {
                username,
                id,
                fields,
            } => {
                let mut input = fields.input(Some(username), stdin)?;
                input.id = id;
                json(app.create_user(ctx, input).await?)
            }
            UserCommand::CreateWithList { file } => {
                // The size the HTTP API accepts for a JSON body.
                let content = read_input(&file, stdin, MAX_IMAGE_BYTES)?;
                let users: Vec<UserInput> = serde_json::from_slice(&content)
                    .map_err(|e| Error::invalid(format!("not a JSON array of users: {e}")))?;
                json(app.create_users(ctx, users).await?)
            }
            UserCommand::Login { username } => {
                let password = read_password(stdin)?;
                let username = app.login(ctx, &username, &password).await?;
                Ok(format!("logged in as {username}"))
            }
            UserCommand::Logout => Ok("logged out".into()),
            UserCommand::Get { username } => json(app.get_user(ctx, &username).await?),
            UserCommand::Update {
                username,
                new_username,
                fields,
            } => {
                let input = fields.input(new_username, stdin)?;
                json(app.update_user(ctx, &username, input).await?)
            }
            UserCommand::Delete { username } => {
                app.delete_user(ctx, &username).await?;
                Ok("user deleted".into())
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn the_command_definitions_are_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn categories_and_tags_take_an_optional_id() {
        let label = |id, name: &str| Label {
            id,
            name: name.to_string(),
        };
        assert_eq!(labelled("Dogs").unwrap(), label(None, "Dogs"));
        assert_eq!(labelled("7:Dogs").unwrap(), label(Some(7), "Dogs"));
        assert_eq!(labelled("size:large").unwrap(), label(None, "size:large"));
    }

    #[test]
    fn the_store_can_be_chosen_by_flag() {
        let args = ["petstore", "--store", "sqlite", "store", "inventory"];
        assert_eq!(Cli::try_parse_from(args).unwrap().store, StoreKind::Sqlite);
        assert!(Cli::try_parse_from(["petstore", "--store", "mysql"]).is_err());
    }

    #[test]
    fn an_unknown_status_is_a_usage_error() {
        let parse = Cli::try_parse_from(["petstore", "pet", "find-by-status", "lost"]);
        let message = parse.err().expect("rejected").to_string();
        assert!(message.contains("available"), "{message}");
    }
}
