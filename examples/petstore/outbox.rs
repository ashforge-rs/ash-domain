//! The transactional outbox: every change writes a row to `events` inside the
//! transaction that makes the change, so the two commit or roll back together.
//!
//! Publishing those rows (to Kafka, a webhook, …) is a relay's job, and this
//! example has none: the events stay in the table.

use ash_domain::value::{Record, Value};
use ash_domain::{DataLayer, DomainEvent, Error, EventStager, Result, async_trait};

pub struct Outbox;

#[async_trait]
impl EventStager for Outbox {
    async fn stage(&self, event: &DomainEvent, txn: &dyn DataLayer) -> Result<()> {
        // The created or updated row, or a destroyed row as it was.
        for record in &event.records {
            let resource_id = record
                .get("id")
                .cloned()
                .ok_or_else(|| Error::invalid("a staged record has no id"))?;
            let row: Record = ash_domain::record! {
                resource: event.resource.clone(),
                resource_id: resource_id,
                action: event.action.clone(),
                kind: event.kind.as_str(),
                actor: event.actor.clone().map(|actor| Value::Map(actor.0)),
                payload: Value::Map(payload(record).0),
                occurred_at: event.at,
            };
            // No id: the database numbers the events.
            txn.create("events", "id", row).await?;
        }
        Ok(())
    }
}

/// What the event carries: the record, minus anything secret. Events travel to
/// other systems, so a password hash must not ride along.
fn payload(record: &Record) -> Record {
    let mut payload = record.clone();
    payload.0.remove("password");
    payload
}
