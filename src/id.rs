//! The [`IdGenerator`] trait — how a primary key is minted when an action's
//! input omits one.
//!
//! ID generation is injectable, exactly like the [`Clock`](crate::Clock) trait:
//! the [`Domain`](crate::Domain) calls its configured generator whenever a
//! `create` supplies no primary key. The default ([`DefaultIdGenerator`]) mints
//! a random UUID v4 string, unique across restarts and processes.
//! Swap in your own (ULIDs, snowflake ids, a prefixed id per resource, a
//! seeded one for reproducible tests, …) with
//! [`DomainBuilder::id_generator`](crate::DomainBuilder::id_generator). A plain
//! function is enough:
//!
//! ```
//! use ash_domain::{Domain, Resource};
//!
//! /// `todo_1a2b…`: the resource name, then a random suffix.
//! fn prefixed(resource: &str, _pk: &str) -> String {
//!     format!("{resource}_{:x}", rand_suffix())
//! }
//! # fn rand_suffix() -> u64 { 42 }
//!
//! # #[derive(Resource, Default)]
//! # struct Todo { #[attribute(primary_key)] id: String }
//! let domain = Domain::builder()
//!     .register::<Todo>()
//!     .id_generator(prefixed)
//!     .permissive()
//!     .build();
//! # let _ = domain;
//! ```
//!
//! A closure works too, with its argument types written out:
//! `.id_generator(|resource: &str, _pk: &str| …)`. For a generator with state
//! of its own, implement [`IdGenerator`] on a type.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::value::Value;

/// Mints primary-key values for new records whose input omitted the key.
///
/// Registered on a [`Domain`](crate::Domain) via
/// [`DomainBuilder::id_generator`](crate::DomainBuilder::id_generator) (default: [`DefaultIdGenerator`]).
/// Any function `fn(resource: &str, pk: &str) -> impl Into<Value>` is one; implement
/// the trait on a type when the generator needs state of its own. Nothing about
/// the core is tied to any particular id shape.
pub trait IdGenerator: Send + Sync {
    /// Generate a primary-key value for a new `resource` record whose key
    /// attribute is named `pk`. Called only when the input did not supply the
    /// key, so the returned value should be unique for the resource.
    fn next_id(&self, resource: &str, pk: &str) -> Value;
}

/// A function `(resource, pk) -> id` is an id generator.
impl<F, V> IdGenerator for F
where
    F: Fn(&str, &str) -> V + Send + Sync,
    V: Into<Value>,
{
    fn next_id(&self, resource: &str, pk: &str) -> Value {
        self(resource, pk).into()
    }
}

/// The default generator: a random [UUID v4] string such as
/// `"6f9619ff-8b86-4d01-b42d-00cf4fc964ff"`.
///
/// The 122 random bits come from the standard library's randomly keyed hasher
/// (seeded from the operating system) applied to a counter, so ids are unique
/// across restarts, processes and machines without any extra dependency. They
/// are identifiers, not secrets: don't use them as tokens.
///
/// [UUID v4]: https://www.rfc-editor.org/rfc/rfc9562#name-uuid-version-4
pub struct DefaultIdGenerator {
    keys: RandomState,
    seq: AtomicU64,
}

impl Default for DefaultIdGenerator {
    fn default() -> Self {
        Self {
            keys: RandomState::new(),
            seq: AtomicU64::new(0),
        }
    }
}

impl IdGenerator for DefaultIdGenerator {
    fn next_id(&self, _resource: &str, _pk: &str) -> Value {
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        let hi = self.keys.hash_one((n, 0u8));
        let lo = self.keys.hash_one((n, 1u8));
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&hi.to_be_bytes());
        b[8..].copy_from_slice(&lo.to_be_bytes());
        b[6] = (b[6] & 0x0f) | 0x40; // version 4
        b[8] = (b[8] & 0x3f) | 0x80; // RFC 9562 variant
        let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
        Value::Str(format!(
            "{}-{}-{}-{}-{}",
            &hex[0..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..32]
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_v4_uuids_and_differ_across_generators() {
        let a = DefaultIdGenerator::default();
        let b = DefaultIdGenerator::default();
        let ids: std::collections::HashSet<String> = (0..1_000)
            .flat_map(|_| [a.next_id("t", "id"), b.next_id("t", "id")])
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            ids.len(),
            2_000,
            "no collisions within or across generators"
        );
        let id = a.next_id("t", "id");
        let id = id.as_str().unwrap();
        assert_eq!(id.len(), 36);
        assert_eq!(&id[14..15], "4", "version nibble");
        assert!(
            matches!(&id[19..20], "8" | "9" | "a" | "b"),
            "variant nibble"
        );
    }
}
