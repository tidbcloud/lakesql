# TiDB Cloud Lake Driver

TiDB Cloud Lake REST SQL client

[![crates.io](https://img.shields.io/crates/v/lake-driver.svg)](https://crates.io/crates/lake-driver)
![License](https://img.shields.io/crates/l/lake-driver.svg)

## Usage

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
let row = conn.query_row("SELECT * FROM books").await.unwrap();
let (title, author, date): (String, String, chrono::NaiveDate) = row.unwrap().try_into().unwrap();
println!("{} {} {}", title, author, date);

// Using Builder pattern for better flexibility
let row = conn.query("SELECT * FROM books WHERE title = ?")
    .bind(params!["The Little Prince"])
    .one()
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

The driver supports multiple parameter binding styles:

```rust
// Positional parameters (PostgreSQL style)
let row = conn.query("SELECT $1, $2, $3, $4")
    .bind((3, false, 4, "55"))
    .one()
    .await.unwrap();

// Named parameters
let params = params! {a => 3, b => false, c => 4, d => "55"};
let row = conn.query("SELECT :a, :b, :c, :d")
    .bind(params)
    .one()
    .await.unwrap();

// Question mark placeholders  
let row = conn.query("SELECT ?, ?, ?, ?")
    .bind((3, false, 4, "55"))
    .one()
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
let mut query = conn.query("SELECT * FROM books");
if let Some(author_filter) = author_name {
    query = query.bind(params![author_filter]);
}
let books = query.all().await?;

// Different execution modes
let single_book = conn.query("SELECT * FROM books LIMIT 1").one().await?;
let all_books = conn.query("SELECT * FROM books").all().await?;
let book_stream = conn.query("SELECT * FROM books").iter().await?;
let book_stats = conn.query("SELECT COUNT(*) FROM books").iter_ext().await?;
```

### ORM Support

Use `#[derive(serde_bend)]` for a struct you want to query and insert. `Clone`
is not required. For nullable fields such as `Option<String>`, `None` is
written as SQL `NULL`. `insert.write()` rejects rows containing `NaN` or
infinity before buffering them.

The derive reads result columns by position, not by name. Column k is read into
the k-th field that is not marked `skip_deserializing`, in declaration order.
A field marked `skip_deserializing` takes no column and is initialized with
`Default`. `?fields` expands to the columns of exactly those fields, in the
same order, so `SELECT ?fields` always lines up with the struct. If you write
the column list yourself or use `SELECT *`, keep it in field order: columns of
compatible types that are out of order are read into the wrong fields without
an error. A result with fewer columns than the struct reads is an error;
extra trailing columns are ignored.

`#[serde_bend(rename = "...")]` changes only the column name generated for
`?fields` and for inserts; it does not affect how results are read. Use the
logical column name without SQL quotes (for example, `rename = "User ID"`).
The driver quotes column names in `?fields` and generated inserts.
`skip_serializing` excludes a field from inserts, which list the remaining
fields in declaration order.

```rust
use lake_driver::{params, serde_bend};

#[derive(serde_bend, Clone, Debug)]
struct Book {
    title: String,
    author: String,
    #[serde_bend(rename = "publication_date")]
    date: chrono::NaiveDate,
}

// `?fields` expands to the columns Book reads, including publication_date.
let cursor = conn.query_as::<Book>("SELECT ?fields FROM books WHERE author = ?")
    .bind(params!["Antoine de Saint-Exupéry"])
    .await?;

let books = cursor.fetch_all().await?;
for book in books {
    println!("{:?}", book);
}

// Insert typed objects  
let mut insert = conn.insert::<Book>("books").await?;
insert.write(&Book {
    title: "New Book".to_string(),
    author: "New Author".to_string(), 
    date: chrono::NaiveDate::from_ymd_opt(2024, 1, 1).unwrap(),
}).await?;
let inserted = insert.end().await?;
```

Replace `#[derive(TryFromRow)]` with `#[derive(serde_bend)]` plus
`#[serde_bend(read_only)]` when the struct is only used for reads. Columns are
still read by position, so existing queries keep working; unlike `TryFromRow`,
extra trailing columns are ignored instead of rejected. A read-only struct
works with `query_as`, `cursor_as`, and `?fields`, but cannot be used with
`insert`. Its field types only need the read conversion from `Value` (or
`Default` for fields skipped on read).

```rust
use lake_driver::serde_bend;

#[derive(serde_bend)]
#[serde_bend(read_only)]
struct BookView {
    title: String,
    #[serde_bend(rename = "publication_date")]
    date: chrono::NaiveDate,
    note: Option<String>,
}
```

If you implemented `RowORM` by hand, move `query_field_names` to a separate
`impl FromRowORM` and keep the insert methods in `impl RowORM`.

If you used `serde_bend` before this release, a `skip_deserializing` field
used to occupy a column position when reading. It now takes none, which makes
`SELECT ?fields` line up. If such a field sits before other read fields and
you select its column anyway (for example with `SELECT *`), drop that column
from the query, or the following fields are read from the wrong columns.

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
| `DECIMAL`   | `String`                |
| `DATE`      | `chrono::NaiveDate`     |
| `TIMESTAMP` | `chrono::NaiveDateTime`, `chrono::DateTime<chrono_tz::Tz>` |
| `TIMESTAMP_TZ` | `chrono::DateTime<chrono::FixedOffset>` |
| `VARCHAR`   | `String`                |
| `BINARY`    | `Vec<u8>`               |

### Timestamp representation

`Value::Timestamp` holds a `chrono::DateTime<chrono_tz::Tz>` in the session
zone. `Value::TimestampTz` holds a `chrono::DateTime<chrono::FixedOffset>`
with the server's offset. Conversion to `chrono::NaiveDateTime` returns UTC.
The `zoned_to_chrono_*` helpers are no longer needed.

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
let row = conn.query_row("SELECT * FROM example LIMIT 1").await.unwrap();
let (data,): (String,) = row.unwrap().try_into().unwrap();
let value: serde_json::Value = serde_json::from_str(&data).unwrap();
println!("{:?}", value);
```

## Migration from Old API

If you're upgrading from an older version, here's how to migrate:

```rust
// Old API
conn.exec("INSERT INTO test VALUES (?)", params![1]).await?;
conn.query_all("SELECT * FROM test WHERE id = ?", params![1]).await?;

// New Builder API (recommended)
conn.exec("INSERT INTO test VALUES (?)").bind(params![1]).await?;
conn.query("SELECT * FROM test WHERE id = ?").bind(params![1]).all().await?;

// Or use direct methods (compatible)
conn.query_all("SELECT * FROM test").await?;
```
