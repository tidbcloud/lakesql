# TiDB Cloud Lake Driver

TiDB Cloud Lake REST SQL client

[![crates.io](https://img.shields.io/crates/v/lake-driver.svg)](https://crates.io/crates/lake-driver)
![License](https://img.shields.io/crates/l/lake-driver.svg)

## Usage

### Structured errors

`lake_driver::Error` exposes `sql_state()`, `code()`, `query_id()` and
`attempts()`. `code()` is the numeric server error code when available;
`sql_state()` also classifies client-side failures and maps numeric codes from
older servers. `query_id()` helps locate a query but does not prove it was sent.
`attempts()` counts sends of the failed request, including the first; it is zero
for errors raised before sending and for local result conversions.

Match on `sql_state()` instead of the old `Error` enum variants or formatted
error text. For example, `22023` means an invalid argument, `08P01` means the
response does not follow the protocol, and `22000` means a valid value could not
be converted to the requested Rust type. `08001` means the request did not reach
a server that could run it; `08007` means the outcome is unknown, so do not
blindly retry a statement that can have side effects.

`TryFrom<Row>` for tuples and the existing row derives now return the driver's
`Error`, so callers returning `lake_driver::Result` can use `?` directly.
Replace `params.merge(other)` with `params.try_merge(other)?` to handle a
mismatched binding style without panicking.

### REST connection options

- `catalog=<name>` sets the initial catalog. In `lake://root@localhost:8000/db1?catalog=iceberg`, `db1` is resolved in the `iceberg` catalog.
- `server_side_params=enable|disable` controls parameter binding. By default (`enable`), the driver sends bound values separately from the SQL. Set it to `disable` to have the driver format bound values into the SQL before sending it.

These options apply only to REST connections.

### Basic Operations

```rust
use lake_driver::Client;

let dsn = "lake://root:@localhost:8000/default?sslmode=disable".to_string();
let client = Client::new(dsn);
let conn = client.get_conn().await.unwrap();

// Execute DDL
let sql_create = "CREATE TABLE books (
    title VARCHAR,
    author VARCHAR,
    date Date
);";
conn.exec(sql_create).await.unwrap();

// Execute DML
let sql_insert = "INSERT INTO books VALUES ('The Little Prince', 'Antoine de Saint-Exupéry', '1943-04-06');";
conn.exec(sql_insert).await.unwrap();

conn.close().await
```

### Query Operations

#### Query Single Row

```rust
// Simple query
let row = conn.query("SELECT * FROM books").first().await.unwrap();
let (title, author, date): (String, String, chrono::NaiveDate) = row.unwrap().try_into().unwrap();
println!("{} {} {}", title, author, date);

// Using Builder pattern for better flexibility
let row = conn.query("SELECT * FROM books WHERE title = ?")
    .bind(params!["The Little Prince"])
    .first()
    .await.unwrap();
```

#### Query Multiple Rows

```rust
// Get all rows
let rows = conn.query("SELECT * FROM books").all().await.unwrap();
for row in rows {
    let (title, author, date): (String, String, chrono::NaiveDate) = row.try_into().unwrap();
    println!("{} {} {}", title, author, date);
}

// Stream processing for large datasets
let mut iter = conn.query("SELECT * FROM books").iter().await.unwrap();
while let Some(row) = iter.next().await {
    let (title, author, date): (String, String, chrono::NaiveDate) = row.unwrap().try_into().unwrap();
    println!("{} {} {}", title, author, date);
}
```

### Parameter Bindings

Use one placeholder style per statement: `?`, `$1` through `$n`, or `:name`.
Supply exactly the referenced parameters. Named and numbered placeholders may
repeat. Missing, unused or mixed parameters return SQLSTATE `22023` before
submission when the driver can parse the SQL. With nonempty positional parameters,
`$n` binds on the client. With named or empty parameters, `$n` is preserved as a
column reference, so `SELECT $1 FROM @s WHERE $1 > :min` binds only `:min`.
For SQL the local parser cannot recognize, native binding forwards the original
SQL and parameters to the server; client-side binding and `format_sql` fail.
Queries without `.bind()` do not require local parsing.

`Params` is opaque. Use tuples, `params!`, `Params::positional(values)` or
`Params::named(map)`. Custom `Param` implementations supply `as_json_value()`;
the driver renders SQL literals. Both `params.replace(sql)?` and
`conn.format_sql(sql, params)?` now return `Result<String>`.

Non-finite floats bind as the strings `NaN`, `inf`, and `-inf` because JSON
cannot represent them as numbers. A `FLOAT` or `DOUBLE` column converts them
on insert. `SELECT ?` returns a string for these values; use `SELECT ?::DOUBLE`
for a floating-point result. `None` still binds as SQL `NULL`.

The driver supports multiple parameter binding styles:

```rust
// Positional parameters (PostgreSQL style)
let row = conn.query("SELECT $1, $2, $3, $4")
    .bind((3, false, 4, "55"))
    .first()
    .await.unwrap();

// Named parameters
let params = params! {a => 3, b => false, c => 4, d => "55"};
let row = conn.query("SELECT :a, :b, :c, :d")
    .bind(params)
    .first()
    .await.unwrap();

// Question mark placeholders  
let row = conn.query("SELECT ?, ?, ?, ?")
    .bind((3, false, 4, "55"))
    .first()
    .await.unwrap();

// Insert with parameters
conn.exec("INSERT INTO books VALUES (?, ?, ?)")
    .bind(("New Book", "Author Name", "2024-01-01"))
    .await.unwrap();
```

### Builder Pattern API

The driver provides a flexible Builder pattern for complex queries:

```rust
// Simple execution
conn.exec("CREATE TABLE test (id INT)").await?;

// Conditional parameter binding
let query = if let Some(author_filter) = author_name {
    conn.query("SELECT * FROM books WHERE author = ?").bind((author_filter,))
} else {
    conn.query("SELECT * FROM books")
};
let books = query.all().await?;

// Different execution modes
let single_book = conn.query("SELECT * FROM books LIMIT 1").first().await?;
let all_books = conn.query("SELECT * FROM books").all().await?;
let book_stream = conn.query("SELECT * FROM books").iter().await?;
let book_stats = conn.query("SELECT COUNT(*) FROM books").iter_with_stats().await?;
```

### ORM Support

Derive `FromRow` to read a struct with `query_as`, and `ToRow`
to write it with `insert`. Derive both for a struct you read and write.
`Clone` is not required.

Result columns are read by position, not by name. Column k is read into the
k-th field that is not marked `skip_read` or `skip`, in declaration order.
Skipped fields take no column and are initialized with `Default`. `?fields`
expands to the columns of exactly those fields, in the same order, so
`SELECT ?fields` always lines up with the struct. If you write the column list
yourself or use `SELECT *`, keep it in field order: columns of compatible
types that are out of order are read into the wrong fields without an error.
A result with fewer columns than the struct reads is an error; extra trailing
columns are ignored.

Inserts write every field that is not marked `skip_write` or `skip`, in
declaration order. For nullable fields such as `Option<String>`, `None` is
written as SQL `NULL`. Non-finite floats bind as strings even in nested values.
A `VARIANT` object retains those strings. Prefer server-side binding for
`ARRAY(DOUBLE)`: client-side binding can fail to infer a common type for mixed
arrays such as `[0.5, NaN]`.

Rows are written when `insert.end()` is awaited. The table name passed to `insert` may be qualified (`db.table`) or
quoted, but must be a table name only; anything else is rejected. The driver
uses the Databend PostgreSQL dialect for local validation. Double a backtick
inside a backtick-quoted name, e.g. ``` db.`has``tick` ```.

`?fields` is expanded only where it appears as a placeholder, not inside
string literals, quoted names or comments. Values bound to `query_as`
and `insert` follow the `server_side_params` setting, like
`query` and `exec`.

Field options go in `#[row(...)]`:

- `rename = "..."` sets the column name used by `?fields` and inserts. It does
  not affect how results are read. Use the logical name without SQL quotes
  (for example, `rename = "User ID"`); the driver quotes column names.
- `skip_read` leaves the field out of reads and `?fields`.
- `skip_write` leaves the field out of inserts.
- `skip` does both.

```rust
use lake_driver::{params, FromRow, ToRow};

#[derive(FromRow, ToRow, Debug)]
struct Book {
    title: String,
    author: String,
    #[row(rename = "publication_date")]
    date: chrono::NaiveDate,
}

// `?fields` expands to the columns Book reads, including publication_date.
let books = conn.query_as::<Book>("SELECT ?fields FROM books WHERE author = ?")
    .bind(params!["Antoine de Saint-Exupéry"])
    .all()
    .await?;

let first: Option<Book> = conn.query_as::<Book>("SELECT ?fields FROM books ORDER BY title")
    .first()
    .await?;

use tokio_stream::StreamExt;
let mut rows = conn.query_as::<Book>("SELECT ?fields FROM books").iter().await?;
while let Some(book) = rows.next().await {
    println!("{:?}", book?);
}

// Insert typed objects
let mut insert = conn.insert::<Book>("books")?;
insert.write(&Book {
    title: "New Book".to_string(),
    author: "New Author".to_string(),
    date: chrono::NaiveDate::from_ymd_opt(2024, 1, 1).unwrap(),
}).await?;
let inserted = insert.end().await?;
```

A struct that only derives `FromRow` cannot be inserted, and its field types
only need the read conversion from `Value` (or `Default` for skipped fields).
A struct that only derives `ToRow` needs only the write conversion.

```rust
use lake_driver::FromRow;

#[derive(FromRow)]
struct BookView {
    title: String,
    #[row(rename = "publication_date")]
    date: chrono::NaiveDate,
    note: Option<String>,
}
```

The derives only implement the `FromRow` and `ToRow` traits and add no
methods to your struct, so it can define methods with the same names. To call
`query_field_names`, `insert_field_names` or `to_values` yourself, import the
traits with `use lake_driver::{FromRow, ToRow};`. To implement the traits by
hand, implement `FromRow::from_row` and `FromRow::query_field_names`, or
`ToRow::insert_field_names` and `ToRow::to_values`.

## Type Mapping

[TiDB Cloud Lake Types](https://docs.tidbcloud.com/sql/sql-reference/data-types/)

### General Data Types

| TiDB Cloud Lake    | Rust                    |
| ----------- | ----------------------- |
| `BOOLEAN`   | `bool`                  |
| `TINYINT`   | `i8`,`u8`               |
| `SMALLINT`  | `i16`,`u16`             |
| `INT`       | `i32`,`u32`             |
| `BIGINT`    | `i64`,`u64`             |
| `FLOAT`     | `f32`                   |
| `DOUBLE`    | `f64`                   |
| `DECIMAL`   | `String`, integers, `f32`, `f64` |
| `DATE`      | `chrono::NaiveDate`     |
| `TIMESTAMP` | `chrono::NaiveDateTime`, `chrono::DateTime<chrono_tz::Tz>`, `chrono::DateTime<chrono::Utc>` |
| `TIMESTAMP_TZ` | `chrono::DateTime<chrono::FixedOffset>`, `chrono::DateTime<chrono::Utc>` |
| `TIMESTAMP_NTZ` | `chrono::NaiveDateTime` |
| `VARCHAR`   | `String`                |
| `BINARY`    | `Vec<u8>`               |

### Numeric conversions

A field's numeric type does not have to match its column's type. For example,
`count(*)` returns `UInt64`, which can be read as `i64` or `i32` when the count
fits. A conversion succeeds only when the field type can hold the value:

- An integer type accepts an integer, float or decimal that is in range and has
  no fractional part. Otherwise the read fails with `out of range` or
  `has a fractional part`.
- `f32` and `f64` accept integers, floats and decimals, rounding to the nearest
  value. `f32` rejects finite values beyond its range.
- `bool` accepts booleans and the integers 0 and 1.
- `DATE` can also be read as a number: its days since 1970-01-01.

### Timestamp representation

`Value::Timestamp` holds a `chrono::DateTime<chrono_tz::Tz>` in the session
zone. `Value::TimestampTz` holds a `chrono::DateTime<chrono::FixedOffset>`
with the server's offset. Reading `TIMESTAMP` as `chrono::NaiveDateTime` now
returns the session's wall-clock time, not UTC. For the previous behavior,
read `chrono::DateTime<chrono::Utc>` and call `.naive_utc()`. Both `TIMESTAMP`
and `TIMESTAMP_TZ` can be read as `DateTime<Utc>`.

For both `.bind()` and `ToRow`, `NaiveDate` binds as a date, `NaiveDateTime`
as wall-clock text without an offset (`Value::TimestampNtz`), and `DateTime`
with `Utc`, `chrono_tz::Tz` or `FixedOffset` as text with the numeric offset.
The server casts the text to the destination type. Use `TIMESTAMP_NTZ` to
round-trip a wall clock independently of the session timezone. For `TIMESTAMP`,
a naive input is interpreted in the session timezone; bind an aware value to
identify an instant unambiguously. Strings are passed through unchanged.

The driver preserves microseconds at the SQL bounds in text and Arrow results.
A valid UTC instant can display in local year 10000. Python `datetime` cannot
represent that year; select `to_string(value)` if you need to read it in Python.
JavaScript `Date` has millisecond precision.

### Semi-Structured Data Types

| TiDB Cloud Lake      | Rust            |
| ------------- | --------------- |
| `ARRAY[T]`    | `Vec<T>`        |
| `TUPLE[T, U]` | `(T, U)`        |
| `MAP[K, V]`   | `HashMap<K, V>` |
| `VARIANT`     | `String`        |
| `BITMAP`      | `String`        |
| `GEOMETRY`    | `String`        |
| `GEOGRAPHY`   | `String`        |

Note: `VARIANT` is a json encoded string. Example:

```sql
CREATE TABLE example (
    data VARIANT
);
INSERT INTO example VALUES ('{"a": 1, "b": "hello"}');
```

```rust
let row = conn.query("SELECT * FROM example LIMIT 1").first().await.unwrap();
let (data,): (String,) = row.unwrap().try_into().unwrap();
let value: serde_json::Value = serde_json::from_str(&data).unwrap();
println!("{:?}", value);
```

## Migration from Old API

If you're upgrading from an older version, here's how to migrate:

| Removed Rust API | Replacement |
| --- | --- |
| `#[derive(TryFromRow)]` | `#[derive(FromRow)]`; keep using `row.try_into()` |
| `#[derive(serde_bend)]` and `RowORM` | `FromRow` for reads, `ToRow` for writes, or both |
| `#[serde_bend(rename = "...")]` | `#[row(rename = "...")]` |
| `skip_deserializing` / `skip_serializing` | `#[row(skip_read)]` / `#[row(skip_write)]` |
| `conn.query(sql).cursor_as::<T>()` | `conn.query_as::<T>(sql).iter()` |
| `QueryCursor::fetch()` | `rows.next().await.transpose()?` |
| `T::field_names()` | `<T as FromRow>::query_field_names()` or `<T as ToRow>::insert_field_names()` |
| `Row::from_vec(schema, values)` | `Row::new(schema, values)` |

`FromRow` ignores extra trailing columns. Skipped fields take no column;
when migrating a manual projection, remove any skipped columns before later
read fields, or use `SELECT ?fields`.

```rust
// Old API
conn.exec("INSERT INTO test VALUES (?)", params![1]).await?;
conn.query_all("SELECT * FROM test WHERE id = ?", params![1]).await?;

// Builder API
conn.exec("INSERT INTO test VALUES (?)").bind(params![1]).await?;
conn.query("SELECT * FROM test WHERE id = ?").bind(params![1]).all().await?;
```

Replace `conn.query_row(sql)`, `conn.query_all(sql)`, `conn.query_iter(sql)`,
`conn.query_iter_ext(sql)` with `conn.query(sql).first()`, `.all()`, `.iter()`,
and `.iter_with_stats()`, respectively. `IConnection` and `Connection::inner()` have
been removed, and `RestAPIConnection` is now internal. Obtain a `Connection`
via `Client::get_conn()` and use it directly. For example, use
`conn.query(sql).iter().await?` instead of `conn.inner().query_iter(sql).await?`.

Replace `.one()` with `.first()`. It returns `None` for an empty result and
stops at the first row, so errors on later pages may go unnoticed. Use `.all()`
or consume `.iter()` to completion if you need to observe those errors.

Import `ConnectionInfo`, `Reader`, `QueryBuilder`, `ExecBuilder`, `RowIterator`
and `RowStatsIterator` from `lake_driver`. The `conn` and `rest_api` modules
are private. Both typed and untyped queries use `.first()`, `.all()` or `.iter()`.
For progress events, replace `.iter_ext()` with `.iter_with_stats()`. Discard
progress with `stream.filter_rows()` without awaiting it. Closing a stream
preserves its metadata and all later calls to `next()` return `None`.

Construct inserts with `conn.insert::<Book>("books")?` without `.await`.
