//! The [`DataLayer`], its transactions and the Petstore's two custom reads,
//! written once over a [`Driver`].

use ash_domain::value::{Record, Value};
use ash_domain::{DataLayer, Error, Filter, Query, Result, Transaction, async_trait};

use super::sql::{
    Binds, Kind, PET, Param, STATUS_COUNTS, Table, condition, select, select_list, to_json,
};

/// What one database does its own way. A driver is either a connection pool or
/// one open transaction.
#[async_trait]
pub trait Driver: Send + Sync + Sized + 'static {
    /// The script that creates the tables.
    const SCHEMA: &'static str;
    /// A `LIMIT` that doesn't limit, for an offset without one.
    const NO_LIMIT: &'static str;

    /// The SQL for parameter number `n`, stored in or compared with a `kind`
    /// column.
    fn placeholder(kind: Kind, n: usize) -> String;

    /// The select-list entry that reads a column as the type `decode` expects.
    fn select_expr(kind: Kind, column: &str) -> String;

    /// A `FROM` item over a pet's tags, and the expression for each one's name.
    fn tags() -> (&'static str, &'static str);

    /// Whether this database error code means a value was malformed.
    fn is_malformed(_code: &str) -> bool {
        false
    }

    /// Run a statement and decode the rows it returns as rows of `table`.
    /// `deleting` says how to read a foreign key refusal.
    async fn fetch(
        &self,
        table: &Table,
        sql: &str,
        params: Vec<Param>,
        deleting: bool,
    ) -> Result<Vec<Record>>;

    /// Run a script of several statements.
    async fn execute_script(&self, sql: &'static str) -> Result<()>;

    /// A new transaction on the pool.
    async fn begin(&self) -> Result<Self>;
    async fn commit(self) -> Result<()>;
    async fn rollback(self) -> Result<()>;

    async fn close(&self);
}

/// A [`DataLayer`] over the tables it was opened with.
pub struct SqlLayer<D> {
    pub driver: D,
    pub tables: &'static [Table],
}

impl<D: Driver> SqlLayer<D> {
    fn table(&self, resource: &str) -> Result<&'static Table> {
        self.tables
            .iter()
            .find(|t| t.resource == resource)
            .ok_or_else(|| Error::Unsupported(format!("no table for resource `{resource}`")))
    }

    /// `UPDATE … RETURNING` the row, if `id` exists and (when given) still holds
    /// the expected version. One statement, so check and write are atomic.
    async fn update_row(
        &self,
        table: &Table,
        pk: &str,
        id: &Value,
        changes: &Record,
        expected: Option<(&str, &Value)>,
    ) -> Result<Option<Record>> {
        let mut binds = Binds::<D>::new();
        let mut sets = Vec::new();
        for (name, value) in changes.iter() {
            let (column, kind) = table.column(name)?;
            sets.push(format!("{column} = {}", binds.store(column, kind, value)?));
        }
        let (pk, kind) = table.column(pk)?;
        let mut filter = format!("{pk} = {}", binds.compare(kind, id));
        if let Some((attribute, value)) = expected {
            let (column, kind) = table.column(attribute)?;
            filter.push_str(&format!(" AND {column} = {}", binds.compare(kind, value)));
        }
        let sql = format!(
            "UPDATE {} SET {} WHERE {filter} RETURNING {}",
            table.name,
            sets.join(", "),
            select_list::<D>(table)
        );
        let rows = self
            .driver
            .fetch(table, &sql, binds.into_params(), false)
            .await?;
        Ok(rows.into_iter().next())
    }
}

fn not_found(resource: &str, id: &Value) -> Error {
    Error::NotFound(format!("{resource}/{}", to_json(id)))
}

#[async_trait]
impl<D: Driver> DataLayer for SqlLayer<D> {
    /// Insert the columns `record` carries and return the stored row, so a
    /// database default (such as the event id) comes back with it.
    async fn create(&self, resource: &str, _pk: &str, record: Record) -> Result<Record> {
        let table = self.table(resource)?;
        let mut binds = Binds::<D>::new();
        let mut columns = Vec::new();
        let mut marks = Vec::new();
        for (name, value) in record.iter() {
            let (column, kind) = table.column(name)?;
            columns.push(column);
            marks.push(binds.store(column, kind, value)?);
        }
        let sql = format!(
            "INSERT INTO {} ({}) VALUES ({}) RETURNING {}",
            table.name,
            columns.join(", "),
            marks.join(", "),
            select_list::<D>(table)
        );
        self.driver
            .fetch(table, &sql, binds.into_params(), false)
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| Error::data_layer("the insert returned no row"))
    }

    // `create_many` keeps its default, one `create` per row. The domain calls it
    // inside a transaction, which is what makes a batch all-or-nothing.

    async fn read(&self, query: &Query) -> Result<Vec<Record>> {
        let table = self.table(&query.resource)?;
        let (sql, params) = select::<D>(table, query)?;
        self.driver.fetch(table, &sql, params, false).await
    }

    async fn get(&self, resource: &str, pk: &str, id: &Value) -> Result<Option<Record>> {
        let mut query = Query::new(resource);
        query.filter = Some(Filter::eq(pk, id.clone()));
        Ok(self.read(&query).await?.into_iter().next())
    }

    async fn update(
        &self,
        resource: &str,
        pk: &str,
        id: &Value,
        changes: &Record,
    ) -> Result<Record> {
        let table = self.table(resource)?;
        // SQL has no empty `SET`; with nothing to change, return the row as is.
        let row = if changes.iter().next().is_none() {
            self.get(resource, pk, id).await?
        } else {
            self.update_row(table, pk, id, changes, None).await?
        };
        row.ok_or_else(|| not_found(resource, id))
    }

    async fn update_versioned(
        &self,
        resource: &str,
        pk: &str,
        id: &Value,
        changes: &Record,
        version_attribute: &str,
        expected: &Value,
    ) -> Result<Record> {
        let table = self.table(resource)?;
        let expected = Some((version_attribute, expected));
        if let Some(row) = self.update_row(table, pk, id, changes, expected).await? {
            return Ok(row);
        }
        // Nothing matched: either the row is gone, or someone changed it first.
        match self.get(resource, pk, id).await? {
            Some(_) => Err(Error::Conflict {
                resource: resource.to_string(),
                message: "the row has changed since it was read".to_string(),
            }),
            None => Err(not_found(resource, id)),
        }
    }

    async fn destroy(&self, resource: &str, pk: &str, id: &Value) -> Result<()> {
        let table = self.table(resource)?;
        let mut binds = Binds::<D>::new();
        let filter = condition(table, &Filter::eq(pk, id.clone()), &mut binds)?;
        let sql = format!("DELETE FROM {} WHERE {filter}", table.name);
        // Deleting a row that is already gone is not an error.
        self.driver
            .fetch(table, &sql, binds.into_params(), true)
            .await?;
        Ok(())
    }
}

/// A [`SqlLayer`] whose driver is a transaction is the domain's unit of work.
#[async_trait]
impl<D: Driver> Transaction for SqlLayer<D> {
    async fn commit(self: Box<Self>) -> Result<()> {
        self.driver.commit().await
    }

    async fn rollback(self: Box<Self>) -> Result<()> {
        self.driver.rollback().await
    }
}

/// What the [`Db`](super::Db) needs from a database, whichever it is.
#[async_trait]
pub trait Backend: Send + Sync {
    fn layer(&self) -> &dyn DataLayer;
    async fn begin(&self) -> Result<Box<dyn Transaction>>;
    async fn migrate(&self) -> Result<()>;
    #[cfg(test)]
    async fn execute(&self, sql: &'static str) -> Result<()>;
    async fn count_by_status(&self) -> Result<Vec<Record>>;
    async fn pets_by_tags(&self, tags: &[String]) -> Result<Vec<Record>>;
    async fn close(&self);
}

#[async_trait]
impl<D: Driver> Backend for SqlLayer<D> {
    fn layer(&self) -> &dyn DataLayer {
        self
    }

    async fn begin(&self) -> Result<Box<dyn Transaction>> {
        Ok(Box::new(SqlLayer {
            driver: self.driver.begin().await?,
            tables: self.tables,
        }))
    }

    async fn migrate(&self) -> Result<()> {
        self.driver.execute_script(D::SCHEMA).await
    }

    #[cfg(test)]
    async fn execute(&self, sql: &'static str) -> Result<()> {
        self.driver.execute_script(sql).await
    }

    async fn count_by_status(&self) -> Result<Vec<Record>> {
        let sql = "SELECT status, count(*) AS count FROM pet GROUP BY status";
        self.driver
            .fetch(&STATUS_COUNTS, sql, Vec::new(), false)
            .await
    }

    async fn pets_by_tags(&self, tags: &[String]) -> Result<Vec<Record>> {
        if tags.is_empty() {
            return Ok(Vec::new());
        }
        let mut binds = Binds::<D>::new();
        let names: Vec<_> = tags
            .iter()
            .map(|tag| binds.compare(Kind::Text, &Value::from(tag.as_str())))
            .collect();
        let (from, name) = D::tags();
        let sql = format!(
            "SELECT {} FROM pet WHERE EXISTS (SELECT 1 FROM {from} WHERE {name} IN ({})) \
             ORDER BY pet.id LIMIT 1000",
            select_list::<D>(&PET),
            names.join(", ")
        );
        self.driver
            .fetch(&PET, &sql, binds.into_params(), false)
            .await
    }

    async fn close(&self) {
        self.driver.close().await;
    }
}
