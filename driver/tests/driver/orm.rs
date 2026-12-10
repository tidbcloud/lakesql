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

use std::fmt::Debug;
use std::future::Future;

use chrono::{NaiveDate, NaiveDateTime};
use lake_driver::{serde_bend, Client, Connection, Error, Field, Row, Schema, Value};

use crate::common::DEFAULT_DSN;

async fn prepare() -> Connection {
    let dsn = option_env!("TEST_LAKE_DSN").unwrap_or(DEFAULT_DSN);
    let client = Client::new(dsn.to_string());
    client.get_conn().await.unwrap()
}

#[derive(serde_bend, Debug, PartialEq, Default)]
struct UserRow {
    id: i32,
    #[serde_bend(rename = "user_name")]
    username: String,
    email: String,
    dt: NaiveDate,
    note: Option<String>,

    #[serde_bend(skip_serializing)]
    created_at: NaiveDateTime,
    #[serde_bend(skip_serializing)]
    value: String,

    #[serde_bend(skip_serializing, skip_deserializing)]
    unknown: String,
}

#[tokio::test]
async fn test_orm() -> lake_driver::Result<()> {
    let connection = prepare().await;

    let _ = connection
        .exec(
            "CREATE OR REPLACE TABLE users (
                id INT NOT NULL, 
                user_name STRING NOT NULL, 
                email STRING NOT NULL, 
                dt Date NOT NULL,
                note STRING NULL,
                created_at timestamp default now(),
                value String default 'abc'
            )",
        )
        .await
        .unwrap();

    let test_users = vec![
        UserRow {
            id: 1,
            username: "alice".to_string(),
            email: "alice@example.com".to_string(),
            dt: NaiveDate::from_ymd_opt(2011, 3, 6).unwrap(),
            note: Some("sent an invite".to_string()),
            ..Default::default()
        },
        UserRow {
            id: 2,
            username: "bob".to_string(),
            email: "bob@example.com".to_string(),
            dt: NaiveDate::from_ymd_opt(2011, 3, 7).unwrap(),
            ..Default::default()
        },
        UserRow {
            id: 3,
            username: "charlie".to_string(),
            email: "charlie@example.com".to_string(),
            dt: NaiveDate::from_ymd_opt(2011, 3, 8).unwrap(),
            ..Default::default()
        },
        UserRow {
            id: 4,
            username: "diana".to_string(),
            email: "diana@example.com".to_string(),
            dt: NaiveDate::from_ymd_opt(2011, 3, 9).unwrap(),
            ..Default::default()
        },
    ];

    let mut insert = connection.insert::<UserRow>("users").await?;

    for user in &test_users {
        insert.write(user).await?;
    }

    let rows_inserted = insert.end().await?;
    assert_eq!(
        rows_inserted,
        test_users.len() as i64,
        "Should insert {} rows",
        test_users.len()
    );
    let cursor = connection
        .query_as::<UserRow>("SELECT * FROM users ORDER BY id")
        .await?;

    let retrieved_users = cursor.fetch_all().await?;

    assert_eq!(
        retrieved_users.len(),
        test_users.len(),
        "Retrieved {} users, expected {}",
        retrieved_users.len(),
        test_users.len()
    );

    for (expected, actual) in test_users.iter().zip(retrieved_users.iter()) {
        assert_eq!(actual.id, expected.id);
        assert_eq!(actual.username, expected.username);
        assert_eq!(actual.email, expected.email);
        assert_eq!(actual.dt, expected.dt);
        assert_eq!(actual.note, expected.note);
        assert_eq!(actual.value, "abc");
        assert!(actual.unknown.is_empty());
    }

    let selected = connection
        .query_as::<UserView>("SELECT ?fields FROM users WHERE id = ?")
        .bind((2,))
        .await?
        .fetch_all()
        .await?;
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].username.0, "bob");
    assert_eq!(selected[0].note, None);
    assert!(selected[0].local.is_empty());

    // Explicit projections are read by position; result labels need not match.
    let mut cursor = connection
        .query("SELECT user_name AS name_alias, note AS note_alias FROM users WHERE id = 1")
        .cursor_as::<UserView>()
        .await?;
    let selected = cursor.fetch().await?.unwrap();
    assert_eq!(selected.username.0, "alice");
    assert_eq!(selected.note.as_deref(), Some("sent an invite"));
    assert!(cursor.fetch().await?.is_none());

    let _ = connection.exec("DROP TABLE users").await?;
    Ok(())
}

#[tokio::test]
async fn test_orm_quoted_names_and_nullable_floats() -> lake_driver::Result<()> {
    #[derive(serde_bend, Debug, PartialEq)]
    struct Reading {
        #[serde_bend(rename = "User ID")]
        user_id: i32,
        #[serde_bend(rename = "has`tick")]
        reading_id: i32,
        single_value: Option<f32>,
        double_value: Option<f64>,
    }

    let dsn = option_env!("TEST_LAKE_DSN").unwrap_or(DEFAULT_DSN);
    let separator = if dsn.contains('?') { '&' } else { '?' };
    let connection = Client::new(format!("{dsn}{separator}server_side_params=disable"))
        .get_conn()
        .await?;
    let database = format!(
        "orm_quoted_{}_{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    );
    let table = format!("{database}.readings");
    with_test_database(&connection, &database, async {
        connection
            .exec(&format!(
                "CREATE TABLE {table} (`User ID` INT NOT NULL, `has``tick` INT NOT NULL, single_value FLOAT NULL, double_value DOUBLE NULL)"
            ))
            .await?;
        let mut insert = connection.insert::<Reading>(&table).await?;
        for invalid in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            expect_non_finite_error(
                insert.write(&Reading { user_id: 99, reading_id: 99, single_value: Some(invalid), double_value: None }).await,
            )?;
        }
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            expect_non_finite_error(
                insert.write(&Reading { user_id: 99, reading_id: 99, single_value: None, double_value: Some(invalid) }).await,
            )?;
        }
        let expected = vec![
            Reading { user_id: 1, reading_id: 7, single_value: Some(1.25), double_value: Some(-2.5) },
            Reading { user_id: 2, reading_id: 8, single_value: None, double_value: None },
        ];
        for reading in &expected {
            insert.write(reading).await?;
        }
        check_eq(&insert.end().await?, &2, "inserted row count")?;

        let sql = format!("SELECT ?fields FROM {table} WHERE `has``tick` >= ? ORDER BY `User ID`");
        let rows = connection.query_as::<Reading>(&sql).bind((8,)).await?.fetch_all().await?;
        check_eq(rows.as_slice(), &expected[1..], "query_as rows")?;
        let rows = connection.query(&sql).bind((7,)).cursor_as::<Reading>().await?.fetch_all().await?;
        check_eq(&rows, &expected, "cursor_as rows")
    })
    .await
}

async fn with_test_database(
    connection: &Connection,
    name: &str,
    checks: impl Future<Output = lake_driver::Result<()>>,
) -> lake_driver::Result<()> {
    connection.exec(&format!("CREATE DATABASE {name}")).await?;
    let result = checks.await;
    let cleanup = connection.exec(&format!("DROP DATABASE {name}")).await;
    test_database_result(name, result, cleanup.map(|_| ()))
}

fn test_database_result(
    name: &str,
    result: lake_driver::Result<()>,
    cleanup: lake_driver::Result<()>,
) -> lake_driver::Result<()> {
    match (result, cleanup) {
        (Err(check_error), Err(cleanup_error)) => Err(Error::BadArgument(format!(
            "checks failed for test database {name}: {check_error}; DROP DATABASE also failed: {cleanup_error}"
        ))),
        (result, cleanup) => result.and(cleanup),
    }
}

#[test]
fn test_orm_reports_both_check_and_cleanup_errors() {
    let error = test_database_result(
        "orm_example",
        Err(Error::BadArgument("comparison failed".into())),
        Err(Error::IO("cleanup connection lost".into())),
    )
    .unwrap_err();
    let Error::BadArgument(message) = error else {
        panic!("unexpected error: {error}");
    };
    assert!(message.contains("orm_example"), "{message}");
    assert!(message.contains("comparison failed"), "{message}");
    assert!(message.contains("DROP DATABASE also failed"), "{message}");
    assert!(message.contains("cleanup connection lost"), "{message}");
}

fn check_eq<T: PartialEq + Debug + ?Sized>(
    actual: &T,
    expected: &T,
    label: &str,
) -> lake_driver::Result<()> {
    if actual != expected {
        return Err(Error::BadArgument(format!(
            "{label}: expected {expected:?}, got {actual:?}"
        )));
    }
    Ok(())
}

fn expect_non_finite_error(result: lake_driver::Result<()>) -> lake_driver::Result<()> {
    match result {
        Err(Error::BadArgument(message)) if message.contains("non-finite float") => Ok(()),
        other => Err(Error::BadArgument(format!(
            "expected non-finite float error, got {other:?}"
        ))),
    }
}

#[tokio::test]
async fn test_orm_disposable_database_cleaned_after_failed_comparison() -> lake_driver::Result<()> {
    let connection = prepare().await;
    let database = format!(
        "orm_clean_{}_{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    );
    let result = with_test_database(&connection, &database, async {
        connection
            .exec(&format!("CREATE TABLE {database}.probe (id INT)"))
            .await?;
        check_eq(&2, &1, "deliberately failing comparison")
    })
    .await;
    let database_row = connection
        .query("SELECT name FROM system.databases WHERE name = ?")
        .bind((database,))
        .one()
        .await?;
    assert!(
        database_row.is_none(),
        "the failed comparison left its database behind"
    );
    assert!(
        matches!(result, Err(Error::BadArgument(message)) if message == "deliberately failing comparison: expected 1, got 2")
    );
    Ok(())
}

#[test]
fn test_usage_patterns() {
    assert_eq!(
        UserRow::field_names(),
        vec!["id", "user_name", "email", "dt", "note"]
    );

    let user = UserRow {
        id: 123,
        username: "alice".to_string(),
        email: "alice@example.com".to_string(),
        dt: NaiveDate::from_ymd_opt(2011, 3, 6).unwrap(),
        ..Default::default()
    };

    let values = user.to_values();
    assert_eq!(values.len(), 5);
    assert_eq!(values[4], Value::Null);
}

#[allow(dead_code)]
#[derive(serde_bend, Debug, Clone, Default)]
struct TestFieldExclusionStruct {
    id: i32,
    username: String,

    #[serde_bend(skip_serializing)]
    created_at: String,

    #[serde_bend(skip_deserializing)]
    password: String,

    #[serde_bend(skip_serializing, skip_deserializing)]
    internal_field: String,
}

#[test]
fn test_comprehensive_field_exclusion() {
    // Test query field names (exclude skip_deserializing and skip_both)
    let query_fields = TestFieldExclusionStruct::query_field_names();
    assert_eq!(query_fields, vec!["id", "username", "created_at"]);

    // Test insert field names (exclude skip_serializing and skip_both)
    let insert_fields = TestFieldExclusionStruct::insert_field_names();
    assert_eq!(insert_fields, vec!["id", "username", "password"]);

    // Test backward compatibility
    let default_fields = TestFieldExclusionStruct::field_names();
    assert_eq!(default_fields, vec!["id", "username", "password"]);
}

#[test]
fn test_field_exclusion() {
    // Test that query fields exclude skip_deserializing fields
    // UserRow has: created_at (skip_serializing), value (skip_serializing), unknown (skip_both)
    // Query should include: id, user_name, email, dt, created_at, value (everything except skip_deserializing/skip_both)
    let query_fields = UserRow::query_field_names();
    assert_eq!(
        query_fields,
        vec![
            "id",
            "user_name",
            "email",
            "dt",
            "note",
            "created_at",
            "value"
        ]
    );

    // Test that insert fields exclude skip_serializing fields
    // Insert should exclude: created_at, value, unknown (all skip_serializing fields)
    let insert_fields = UserRow::insert_field_names();
    assert_eq!(
        insert_fields,
        vec!["id", "user_name", "email", "dt", "note"]
    );

    // For backward compatibility, field_names should match insert_fields
    let default_fields = UserRow::field_names();
    assert_eq!(default_fields, insert_fields);
}

#[derive(Debug)]
struct ReadOnlyName(String);

impl TryFrom<Value> for ReadOnlyName {
    type Error = Error;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        String::try_from(value).map(Self)
    }
}

#[derive(serde_bend, Debug)]
#[serde_bend(read_only)]
struct UserView {
    #[serde_bend(rename = "user_name")]
    username: ReadOnlyName,
    #[serde_bend(skip_deserializing)]
    local: String,
    note: Option<String>,
}

fn make_row(columns: &[(&str, Value)]) -> Row {
    let fields = columns
        .iter()
        .map(|(name, value)| Field {
            name: (*name).to_owned(),
            data_type: value.get_type(),
        })
        .collect();
    let values = columns.iter().map(|(_, value)| value.clone()).collect();
    Row::new(Schema::from_vec(fields).into(), values)
}

#[test]
fn serde_bend_read_only_reads_by_position_and_skips_fields() {
    // `local` is skip_deserializing, so it takes no column: column 1 is read into
    // `username` and column 2 into `note`. `?fields` lists the same columns.
    assert_eq!(UserView::query_field_names(), ["user_name", "note"]);
    // Result labels are not used for matching, and trailing columns are ignored.
    let view = UserView::try_from(make_row(&[
        ("name_alias", "alice".into()),
        ("note_alias", "extra notes".into()),
        ("ignored", false.into()),
    ]))
    .unwrap();
    assert_eq!(view.username.0, "alice");
    assert_eq!(view.note.as_deref(), Some("extra notes"));
    assert_eq!(view.local, "");

    let view = UserView::try_from(make_row(&[
        ("user_name", "alice".into()),
        ("note", Value::Null),
    ]))
    .unwrap();
    assert_eq!(view.note, None);

    // Two fields may read the same column name; `?fields` selects it twice.
    #[derive(serde_bend, Debug)]
    #[serde_bend(read_only)]
    struct Price {
        #[serde_bend(rename = "amount")]
        raw: String,
        #[serde_bend(rename = "amount")]
        copy: String,
    }
    assert_eq!(Price::query_field_names(), ["amount", "amount"]);
    let price = Price::try_from(make_row(&[
        ("amount", "100".into()),
        ("amount", "100".into()),
    ]))
    .unwrap();
    assert_eq!((price.raw.as_str(), price.copy.as_str()), ("100", "100"));
}

#[test]
fn serde_bend_rejects_missing_and_mismatched_columns() {
    for (row, expected) in [
        (
            make_row(&[("user_name", "alice".into())]),
            [
                "column 2",
                "missing column for `note`",
                // The closing quote checks for "1 column", not "1 columns".
                "the result has 1 column\"",
            ],
        ),
        (
            // A reordered projection with incompatible types names both columns.
            make_row(&[("note", false.into()), ("user_name", "alice".into())]),
            [
                "column 1 `note`",
                "expected column `user_name`",
                "cannot convert from Boolean",
            ],
        ),
    ] {
        let error = UserView::try_from(row).unwrap_err();
        assert!(matches!(error, Error::Convert(_)));
        let message = error.to_string();
        for part in expected {
            assert!(message.contains(part), "{message}");
        }
    }
}

#[test]
fn serde_bend_nullable_write_does_not_require_clone_or_misread_rename() {
    #[derive(serde_bend)]
    struct NullableRow {
        #[serde_bend(rename = "skip_serializing_flag")]
        flag: Option<bool>,
        note: Option<String>,
    }

    assert_eq!(
        NullableRow::insert_field_names(),
        ["skip_serializing_flag", "note"]
    );
    let row = NullableRow {
        flag: Some(true),
        note: None,
    };
    let values = row.to_values();
    assert_eq!(values, [Value::Boolean(true), Value::Null]);
}
