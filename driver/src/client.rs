// Copyright 2025 TiDB Cloud
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use log::error;
use once_cell::sync::Lazy;
use std::path::Path;
use std::str::FromStr;
use std::sync::OnceLock;
use url::Url;

use crate::conn::IConnection;
use crate::params::parse_statement;
use crate::placeholder::PlaceholderVisitor;
use crate::ConnectionInfo;
use crate::Params;

use databend_common_ast::ast::quote::QuotedIdent;
use databend_common_ast::ast::Statement;
use lake_client::PresignedResponse;
use lake_driver_core::error::{Error, Result};
use lake_driver_core::rows::{Row, RowIterator, RowStatsIterator, ServerStats};
use lake_driver_core::value::{NumberValue, Value};
use tokio_stream::StreamExt;

use crate::rest_api::RestAPIConnection;

static VERSION: Lazy<String> = Lazy::new(|| {
    let version = option_env!("CARGO_PKG_VERSION").unwrap_or("unknown");
    version.to_string()
});

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum LoadMethod {
    Stage,
    Streaming,
}

fn statement_is_dml(statement: Option<&Statement>) -> bool {
    match statement {
        Some(Statement::StatementWithSettings { stmt, .. }) => statement_is_dml(Some(stmt)),
        Some(
            Statement::Insert(_)
            | Statement::InsertMultiTable(_)
            | Statement::Replace(_)
            | Statement::MergeInto(_)
            | Statement::Delete(_)
            | Statement::Update(_)
            | Statement::CopyIntoTable(_),
        ) => true,
        _ => false,
    }
}

impl FromStr for LoadMethod {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "stage" => Ok(LoadMethod::Stage),
            "streaming" => Ok(LoadMethod::Streaming),
            _ => Err(Error::BadArgument(format!("invalid load method: {s}"))),
        }
    }
}

#[derive(Clone)]
pub struct Client {
    dsn: String,
    name: String,
}

use crate::conn::Reader;

pub struct Connection {
    inner: Box<dyn IConnection>,
}

impl Client {
    pub fn new(dsn: String) -> Self {
        let name = format!("lake-driver-rust/{}", VERSION.as_str());
        Self { dsn, name }
    }

    pub fn with_name(mut self, name: String) -> Self {
        self.name = name;
        self
    }

    pub async fn get_conn(&self) -> Result<Connection> {
        let u = Url::parse(&self.dsn)?;
        match u.scheme() {
            "databend" | "databend+http" | "databend+https" | "lake" | "lake+http"
            | "lake+https" => {
                let conn = RestAPIConnection::try_create(&self.dsn, self.name.clone()).await?;
                Ok(Connection {
                    inner: Box::new(conn),
                })
            }
            _ => Err(Error::Parsing(format!(
                "Unsupported scheme: {}",
                u.scheme()
            ))),
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Err(e) = self.inner.close_with_spawn() {
            error!("fail to close connection: {}", e);
        }
    }
}

impl Connection {
    pub fn inner(&self) -> &dyn IConnection {
        self.inner.as_ref()
    }

    pub async fn info(&self) -> ConnectionInfo {
        self.inner.info().await
    }
    pub async fn close(&self) -> Result<()> {
        self.inner.close().await
    }

    pub fn last_query_id(&self) -> Option<String> {
        self.inner.last_query_id()
    }

    pub async fn version(&self) -> Result<String> {
        self.inner.version().await
    }

    pub fn format_sql<P: Into<Params> + Send>(&self, sql: &str, params: P) -> String {
        let params = params.into();
        params.replace(sql)
    }

    /// Cancel a running REST query by ID. If the query is tracked by this
    /// connection, use its original HTTP query session. Otherwise, run SQL
    /// `KILL QUERY` without joining this connection's transaction or changing
    /// `last_query_id`. Cross-connection cancellation needs server support
    /// (v1.2.966-nightly or later) and the server's cancellation privileges.
    pub async fn kill_query(&self, query_id: &str) -> Result<()> {
        self.inner.kill_query(query_id).await
    }

    pub fn query(&self, sql: &str) -> QueryBuilder<'_> {
        QueryBuilder::new(self, sql)
    }

    pub fn exec(&self, sql: &str) -> ExecBuilder<'_> {
        ExecBuilder::new(self, sql)
    }

    pub async fn query_iter(&self, sql: &str) -> Result<RowIterator> {
        QueryBuilder::new(self, sql).iter().await
    }

    pub async fn query_iter_ext(&self, sql: &str) -> Result<RowStatsIterator> {
        QueryBuilder::new(self, sql).iter_ext().await
    }

    pub async fn query_row(&self, sql: &str) -> Result<Option<Row>> {
        QueryBuilder::new(self, sql).one().await
    }

    pub async fn query_all(&self, sql: &str) -> Result<Vec<Row>> {
        QueryBuilder::new(self, sql).all().await
    }

    /// Get presigned url for a given operation and stage location.
    /// The operation can be "UPLOAD" or "DOWNLOAD".
    pub async fn get_presigned_url(
        &self,
        operation: &str,
        stage: &str,
    ) -> Result<PresignedResponse> {
        self.inner.get_presigned_url(operation, stage).await
    }

    pub async fn upload_to_stage(&self, stage: &str, data: Reader, size: u64) -> Result<()> {
        self.inner.upload_to_stage(stage, data, size).await
    }

    pub async fn load_data(
        &self,
        sql: &str,
        data: Reader,
        size: u64,
        method: LoadMethod,
    ) -> Result<ServerStats> {
        self.inner.load_data(sql, data, size, method).await
    }

    pub async fn load_file(&self, sql: &str, fp: &Path, method: LoadMethod) -> Result<ServerStats> {
        self.inner.load_file(sql, fp, method).await
    }

    pub async fn stream_load(
        &self,
        sql: &str,
        data: Vec<Vec<&str>>,
        method: LoadMethod,
    ) -> Result<ServerStats> {
        self.inner.stream_load(sql, data, method).await
    }

    pub fn set_warehouse(&self, warehouse: &str) -> Result<()> {
        self.inner.set_warehouse(warehouse)
    }

    pub fn set_database(&self, database: &str) -> Result<()> {
        self.inner.set_database(database)
    }

    pub fn set_role(&self, role: &str) -> Result<()> {
        self.inner.set_role(role)
    }

    pub fn set_session(&self, key: &str, value: &str) -> Result<()> {
        self.inner.set_session(key, value)
    }

    // PUT file://<path_to_file>/<filename> internalStage|externalStage
    pub async fn put_files(&self, local_file: &str, stage: &str) -> Result<RowStatsIterator> {
        self.inner.put_files(local_file, stage).await
    }

    pub async fn get_files(&self, stage: &str, local_file: &str) -> Result<RowStatsIterator> {
        self.inner.get_files(stage, local_file).await
    }

    // ORM Methods
    pub fn query_as<T>(&self, sql: &str) -> ORMQueryBuilder<'_, T>
    where
        T: FromRowORM,
        T::Error: std::fmt::Display,
    {
        ORMQueryBuilder::new(self, sql)
    }

    pub async fn insert<T>(&self, table_name: &str) -> Result<InsertCursor<'_, T>>
    where
        T: RowORM,
    {
        Ok(InsertCursor::new(self, table_name.to_string()))
    }
}

pub struct QueryCursor<T> {
    iter: RowIterator,
    _phantom: std::marker::PhantomData<T>,
}

impl<T> QueryCursor<T>
where
    T: FromRowORM,
    T::Error: std::fmt::Display,
{
    fn new(iter: RowIterator) -> Self {
        Self {
            iter,
            _phantom: std::marker::PhantomData,
        }
    }

    pub async fn fetch(&mut self) -> Result<Option<T>> {
        use tokio_stream::StreamExt;
        match self.iter.next().await {
            Some(row) => T::decode_row(row?).map(Some),
            None => Ok(None),
        }
    }

    pub async fn next(&mut self) -> Result<Option<T>> {
        self.fetch().await
    }

    pub async fn fetch_all(mut self) -> Result<Vec<T>> {
        let mut rows = Vec::new();
        while let Some(row) = self.fetch().await? {
            rows.push(row);
        }
        Ok(rows)
    }
}

pub struct InsertCursor<'a, T> {
    connection: &'a Connection,
    table_name: String,
    rows: Vec<Vec<Value>>,
    _phantom: std::marker::PhantomData<fn(&T)>,
}

impl<'a, T> InsertCursor<'a, T>
where
    T: RowORM,
{
    fn new(connection: &'a Connection, table_name: String) -> Self {
        Self {
            connection,
            table_name,
            rows: Vec::new(),
            _phantom: std::marker::PhantomData,
        }
    }

    /// Buffer a row for insertion. A row containing a non-finite float is rejected.
    pub async fn write(&mut self, row: &T) -> Result<()> {
        let values = row.to_values();
        for (index, value) in values.iter().enumerate() {
            if contains_non_finite_float(value) {
                return Err(Error::BadArgument(format!(
                    "cannot insert a non-finite float in ORM column {}",
                    index + 1
                )));
            }
        }
        self.rows.push(values);
        Ok(())
    }

    pub async fn end(self) -> Result<i64> {
        if self.rows.is_empty() {
            return Ok(0);
        }
        let connection = self.connection;
        // Generate field names and values for INSERT (exclude skip_serializing)
        let field_names = T::insert_field_names();
        let field_list = quote_orm_columns(&field_names);
        let placeholder_list = (0..field_names.len())
            .map(|_| "?")
            .collect::<Vec<_>>()
            .join(", ");

        let sql = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            self.table_name, field_list, placeholder_list
        );

        let mut total_inserted = 0;
        for values in self.rows {
            let json_values: Vec<serde_json::Value> =
                values.into_iter().map(|v| v.to_json_value()).collect();
            let params = Params::QuestionParams(json_values);
            let inserted = connection.exec(&sql).bind(params).await?;
            total_inserted += inserted;
        }

        Ok(total_inserted)
    }
}

// serde_json replaces non-finite floats with null, which would silently change the row.
fn contains_non_finite_float(value: &Value) -> bool {
    match value {
        Value::Number(NumberValue::Float32(value)) => !value.is_finite(),
        Value::Number(NumberValue::Float64(value)) => !value.is_finite(),
        Value::Array(values) | Value::Tuple(values) => values.iter().any(contains_non_finite_float),
        Value::Map(entries) => entries
            .iter()
            .any(|(key, value)| contains_non_finite_float(key) || contains_non_finite_float(value)),
        Value::Vector(values) => values.iter().any(|value| !value.is_finite()),
        _ => false,
    }
}

// Field names are logical result labels. Quote them only when generating SQL.
fn quote_orm_columns(field_names: &[&str]) -> String {
    field_names
        .iter()
        .map(|name| QuotedIdent(name, '`').to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

fn replace_query_fields_placeholder(sql: &str, field_names: &[&str]) -> String {
    sql.replace("?fields", &quote_orm_columns(field_names))
}

// ORM Query Builder
pub struct ORMQueryBuilder<'a, T> {
    connection: &'a Connection,
    sql: String,
    params: Option<Params>,
    _phantom: std::marker::PhantomData<T>,
}

impl<'a, T> ORMQueryBuilder<'a, T>
where
    T: FromRowORM,
    T::Error: std::fmt::Display,
{
    fn new(connection: &'a Connection, sql: &str) -> Self {
        Self {
            connection,
            sql: sql.to_string(),
            params: None,
            _phantom: std::marker::PhantomData,
        }
    }

    pub fn bind<P: Into<Params> + Send>(mut self, params: P) -> Self {
        self.params = Some(params.into());
        self
    }

    pub async fn execute(self) -> Result<QueryCursor<T>> {
        let sql_with_fields = replace_query_fields_placeholder(&self.sql, &T::query_field_names());
        let final_sql = if let Some(params) = self.params {
            params.replace(&sql_with_fields)
        } else {
            sql_with_fields
        };
        let row_iter = self.connection.inner.query_iter(&final_sql).await?;
        Ok(QueryCursor::new(row_iter))
    }
}

impl<'a, T> std::future::IntoFuture for ORMQueryBuilder<'a, T>
where
    T: FromRowORM + Send + 'a,
    T::Error: std::fmt::Display,
{
    type Output = Result<QueryCursor<T>>;
    type IntoFuture =
        std::pin::Pin<Box<dyn std::future::Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.execute())
    }
}

// Builder pattern for query operations
pub struct QueryBuilder<'a> {
    connection: &'a Connection,
    sql: String,
    params: Option<Params>,
    statement: OnceLock<Option<Statement>>,
}

impl<'a> QueryBuilder<'a> {
    fn new(connection: &'a Connection, sql: &str) -> Self {
        Self {
            connection,
            sql: sql.to_string(),
            params: None,
            statement: OnceLock::new(),
        }
    }

    pub fn bind<P: Into<Params> + Send>(mut self, params: P) -> Self {
        self.params = Some(params.into());
        self
    }

    pub fn is_dml(&self) -> bool {
        statement_is_dml(self.statement())
    }

    pub async fn iter(self) -> Result<RowIterator> {
        if let Some(params) = &self.params {
            if self.should_use_server_side_params() {
                let json_params = params.to_json_value();
                return self
                    .connection
                    .inner
                    .query_iter_with_params(&self.sql, Some(json_params))
                    .await;
            }
        }
        let sql = self.get_final_sql();
        self.connection.inner.query_iter(&sql).await
    }

    pub async fn iter_ext(self) -> Result<RowStatsIterator> {
        if let Some(params) = &self.params {
            if self.should_use_server_side_params() {
                let json_params = params.to_json_value();
                return self
                    .connection
                    .inner
                    .query_iter_ext_with_params(&self.sql, Some(json_params))
                    .await;
            }
        }
        let sql = self.get_final_sql();
        self.connection.inner.query_iter_ext(&sql).await
    }

    pub async fn one(self) -> Result<Option<Row>> {
        if let Some(params) = &self.params {
            if self.should_use_server_side_params() {
                let json_params = params.to_json_value();
                let mut rows = self
                    .connection
                    .inner
                    .query_iter_with_params(&self.sql, Some(json_params))
                    .await?;
                return match rows.next().await {
                    Some(r) => Ok(Some(r?)),
                    None => Ok(None),
                };
            }
        }
        let sql = self.get_final_sql();
        self.connection.inner.query_row(&sql).await
    }

    pub async fn all(self) -> Result<Vec<Row>> {
        if let Some(params) = &self.params {
            if self.should_use_server_side_params() {
                let json_params = params.to_json_value();
                let rows = self
                    .connection
                    .inner
                    .query_iter_with_params(&self.sql, Some(json_params))
                    .await?;
                return rows.collect().await;
            }
        }
        let sql = self.get_final_sql();
        self.connection.inner.query_all(&sql).await
    }

    pub async fn cursor_as<T>(self) -> Result<QueryCursor<T>>
    where
        T: FromRowORM,
        T::Error: std::fmt::Display,
    {
        let sql_with_fields = replace_query_fields_placeholder(&self.sql, &T::query_field_names());
        let final_sql = if let Some(params) = self.params {
            params.replace(&sql_with_fields)
        } else {
            sql_with_fields
        };
        let row_iter = self.connection.inner.query_iter(&final_sql).await?;
        Ok(QueryCursor::new(row_iter))
    }

    fn should_use_server_side_params(&self) -> bool {
        self.connection.inner.supports_server_side_params()
            && !statement_has_dollar_placeholders(self.statement())
    }

    fn get_final_sql(&self) -> String {
        match &self.params {
            Some(params) => params.replace_with_statement(&self.sql, self.statement()),
            None => self.sql.clone(),
        }
    }

    fn statement(&self) -> Option<&Statement> {
        self.statement
            .get_or_init(|| parse_statement(&self.sql))
            .as_ref()
    }
}

// Builder pattern for execution operations
pub struct ExecBuilder<'a> {
    connection: &'a Connection,
    sql: String,
    params: Option<Params>,
    statement: OnceLock<Option<Statement>>,
}

impl<'a> ExecBuilder<'a> {
    fn new(connection: &'a Connection, sql: &str) -> Self {
        Self {
            connection,
            sql: sql.to_string(),
            params: None,
            statement: OnceLock::new(),
        }
    }

    pub fn bind<P: Into<Params> + Send>(mut self, params: P) -> Self {
        self.params = Some(params.into());
        self
    }

    pub async fn execute(self) -> Result<i64> {
        if let Some(ref params) = self.params {
            if self.should_use_server_side_params() {
                let json_params = params.to_json_value();
                return self
                    .connection
                    .inner
                    .exec_with_params(&self.sql, Some(json_params))
                    .await;
            }
        }
        let sql = self.get_final_sql();
        self.connection.inner.exec(&sql).await
    }

    fn should_use_server_side_params(&self) -> bool {
        self.connection.inner.supports_server_side_params()
            && !statement_has_dollar_placeholders(self.statement())
    }

    fn get_final_sql(&self) -> String {
        match &self.params {
            Some(params) => params.replace_with_statement(&self.sql, self.statement()),
            None => self.sql.clone(),
        }
    }

    fn statement(&self) -> Option<&Statement> {
        self.statement
            .get_or_init(|| parse_statement(&self.sql))
            .as_ref()
    }
}

impl<'a> std::future::IntoFuture for ExecBuilder<'a> {
    type Output = Result<i64>;
    type IntoFuture =
        std::pin::Pin<Box<dyn std::future::Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.execute())
    }
}

fn statement_has_dollar_placeholders(statement: Option<&Statement>) -> bool {
    if let Some(statement) = statement {
        let mut visitor = PlaceholderVisitor::new();
        return visitor.has_dollar_positions(statement);
    }
    false
}

/// A struct that can be read from a query result using the ORM API.
pub trait FromRowORM: TryFrom<Row> {
    /// Columns to select when expanding `?fields`.
    fn query_field_names() -> Vec<&'static str>;

    #[doc(hidden)]
    fn decode_row(row: Row) -> Result<Self>
    where
        Self::Error: std::fmt::Display,
    {
        Self::try_from(row).map_err(|e| Error::Parsing(e.to_string()))
    }
}

/// A struct that can be read from a query result and written with `insert`.
/// `serde_bend(read_only)` deliberately does not implement this trait.
///
/// ```compile_fail
/// use lake_driver::{serde_bend, RowORM};
///
/// #[derive(serde_bend)]
/// #[serde_bend(read_only)]
/// struct BookView { title: String }
///
/// fn require_insertable<T: RowORM>() {}
/// require_insertable::<BookView>();
/// ```
pub trait RowORM: FromRowORM {
    /// Alias for `insert_field_names`.
    fn field_names() -> Vec<&'static str> {
        Self::insert_field_names()
    }

    /// Columns to write and the order in which `to_values` returns their values.
    fn insert_field_names() -> Vec<&'static str>;
    fn to_values(&self) -> Vec<Value>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orm_quoted_columns_work_with_client_side_binding() {
        let fields = ["User ID", "有`?`号"];
        let sql = format!(
            "INSERT INTO t ({}) VALUES (?, ?)",
            quote_orm_columns(&fields)
        );
        assert_eq!(
            Params::from((1, 7)).replace(&sql),
            "INSERT INTO t (`User ID`, `有``?``号`) VALUES (1, 7)"
        );
        let sql = replace_query_fields_placeholder("SELECT ?fields FROM t WHERE id = ?", &fields);
        assert_eq!(
            Params::from((7,)).replace(&sql),
            "SELECT `User ID`, `有``?``号` FROM t WHERE id = 7"
        );
    }

    #[test]
    fn orm_detects_nested_non_finite_floats() {
        let value = Value::Array(vec![Value::Tuple(vec![Value::Map(vec![(
            "key".into(),
            Value::Vector(vec![f32::INFINITY]),
        )])])]);
        assert!(contains_non_finite_float(&value));
        assert!(!contains_non_finite_float(&Value::Array(vec![
            1.0_f32.into(),
            1.0_f64.into(),
            Value::Null,
        ])));
    }

    #[tokio::test]
    async fn rejects_removed_transport_schemes() {
        for scheme in [
            "lake+flight",
            "lake+grpc",
            "databend+flight",
            "databend+grpc",
        ] {
            let client = Client::new(format!("{scheme}://localhost"));
            assert!(
                matches!(client.get_conn().await, Err(Error::Parsing(message)) if message == format!("Unsupported scheme: {scheme}"))
            );
        }
    }

    #[test]
    fn test_statement_is_dml() {
        let insert = parse_statement("INSERT INTO t VALUES (1)");
        let update = parse_statement("SETTINGS(max_threads = 1) UPDATE t SET a = 1");
        let query = parse_statement("SELECT * FROM t");

        assert!(statement_is_dml(insert.as_ref()));
        assert!(statement_is_dml(update.as_ref()));
        assert!(!statement_is_dml(query.as_ref()));
    }
}
