# tidbcloudlake-driver

TiDB Cloud Lake Python Client

[![image](https://img.shields.io/pypi/v/tidbcloudlake-driver.svg)](https://pypi.org/project/tidbcloudlake-driver)
![License](https://img.shields.io/pypi/l/tidbcloudlake-driver.svg)
[![image](https://img.shields.io/pypi/pyversions/tidbcloudlake-driver.svg)](https://pypi.org/project/tidbcloudlake-driver)

## Usage

### PEP 249 Cursor Object

```python
from tidbcloudlake_driver import BlockingLakeClient

client = BlockingLakeClient("lake://root:root@localhost:8000/?sslmode=disable")
cursor = client.cursor()

cursor.execute(
    """
    CREATE TABLE test (
        i64 Int64,
        u64 UInt64,
        f64 Float64,
        s   String,
        s2  String,
        d   Date,
        t   DateTime
    )
    """
)
cursor.execute(
    "INSERT INTO test VALUES (?, ?, ?, ?, ?, ?, ?)",
    (1, 1, 1.0, "hello", "world", "2021-01-01", "2021-01-01 00:00:00"),
)
cursor.execute("SELECT * FROM test")
rows = cursor.fetchall()
for row in rows:
    print(row.values())
cursor.close()
```

### Blocking Connection Object

```python
from tidbcloudlake_driver import BlockingLakeClient

client = BlockingLakeClient("lake://root:root@localhost:8000/?sslmode=disable")
conn = client.get_conn()
conn.exec(
    """
    CREATE TABLE test (
        i64 Int64,
        u64 UInt64,
        f64 Float64,
        s   String,
        s2  String,
        d   Date,
        t   DateTime
    )
    """
)
rows = conn.query_iter("SELECT * FROM test")
for row in rows:
    print(row.values())
conn.close()
```

### Asyncio Connection Object

```python
import asyncio
from tidbcloudlake_driver import AsyncLakeClient


async def main():
    client = AsyncLakeClient("lake://root:root@localhost:8000/?sslmode=disable")
    conn = await client.get_conn()
    await conn.exec(
        """
        CREATE TABLE test (
            i64 Int64,
            u64 UInt64,
            f64 Float64,
            s   String,
            s2  String,
            d   Date,
            t   DateTime
        )
        """
    )
    rows = await conn.query_iter("SELECT * FROM test")
    async for row in rows:
        print(row.values())
    await conn.close()


asyncio.run(main())
```

### Parameter bindings

```python
# Test with positional parameters
row = await context.conn.query_row("SELECT ?, ?, ?, ?", (3, False, 4, "55"))
row = await context.conn.query_row(
    "SELECT :a, :b, :c, :d", {"a": 3, "b": False, "c": 4, "d": "55"}
)
row = await context.conn.query_row("SELECT ?", 3)
row = await context.conn.query_row("SELECT ?, ?, ?, ?", params=(3, False, 4, "55"))
```

Parameters and cursor CSV writes accept `datetime.date` and `datetime.datetime`.
Naive datetimes bind without a timezone; aware datetimes include their UTC
_offset_ at that instant. For example, a datetime at noon in UTC+05:30 binds
as `2025-01-01 12:00:00.000000+05:30`. String inputs are not reformatted.

Integers beyond the `Int64` range with up to 76 digits, and finite
`decimal.Decimal` parameters that fit `DECIMAL(76, s)`, bind as exact JSON
numbers instead of being rounded through `float`. Client-side binding renders
them as numeric literals, so `SELECT ?` returns a `Decimal` or `int` with every
digit. Decimals use fixed-point digits, for example `Decimal("1E+3")` as `1000`,
so they are not parsed as `DOUBLE` exponent literals. Values that cannot be
exact on the server, such as `Decimal("1E-1000")`, integers with more than 76
digits and non-finite values, convert through `float` as before.

Server-side binding currently converts fractional numbers and integers beyond
the 64-bit ranges to `DOUBLE`. For exact values, add `server_side_params=disable`
to the DSN.

Cursor `executemany()` writes Decimals and large integers as exact CSV text.

### Parameter validation

For SQL the driver can parse, missing, unused or mixed parameters raise
SQLSTATE `22023` before submission, even with server-side binding enabled.
Pass only the keys referenced by the statement and use one placeholder style
per query. For example, pass `{"id": 1}` to `query_row("SELECT :id", ...)`,
not a shared dictionary with extra keys. Omit `params` for SQL without placeholders.

### First row and non-finite numbers

`query_row()` returns the first row or `None` for an empty result. It releases
remaining pages, so consume the full result to observe errors on later pages.
Non-finite numbers bind as the strings `NaN`, `inf` and `-inf`, not SQL `NULL`.
Use `SELECT ?::DOUBLE` to request a floating-point result.

### Query ID tracking and query management

On a REST connection, `conn.last_query_id()` can return the generated ID while
submission is still in progress. A decoded first response can replace that ID,
even on a SQL error. If the driver knows the request was never sent, it restores
the previous ID unless another query has already updated it.

The value is connection-wide and can change during concurrent queries. It is
`None` before the first query.

```python
# Get the latest query ID, including failed submissions
query_id = conn.last_query_id()
print(f"Last query ID: {query_id}")

# Execute a query and get its ID
await conn.query_row("SELECT 1")
query_id = conn.last_query_id()
print(f"Query ID: {query_id}")

# Cancel a running query by ID, including from another connection
try:
    await conn.kill_query("some-query-id")
    print("Query killed successfully")
except Exception as e:
    print(f"Failed to kill query: {e}")
```

If the REST connection is tracking the query, `kill_query()` uses its original
HTTP query session. A query-not-found response before registration is retried
for up to `wait_time_secs` plus two seconds.

To cancel from another connection, pass the same ID to `other.kill_query()`.
This uses `KILL QUERY` (server v1.2.966-nightly or newer) and leaves `other`'s
transaction and `last_query_id()` unchanged. Users can cancel their own queries;
cancelling another user's query requires global `SUPER`. Error `1053` means no
running query was found; `1063` means permission denied.

## Type Mapping

[TiDB Cloud Lake Types](https://docs.tidbcloud.com/sql/sql-reference/data-types/)

### General Data Types

| TiDB Cloud Lake    | Python               |
| ----------- | -------------------- |
| `BOOLEAN`   | `bool`               |
| `TINYINT`   | `int`                |
| `SMALLINT`  | `int`                |
| `INT`       | `int`                |
| `BIGINT`    | `int`                |
| `FLOAT`     | `float`              |
| `DOUBLE`    | `float`              |
| `DECIMAL`   | `decimal.Decimal`    |
| `DATE`      | `datetime.date`      |
| `TIMESTAMP` | `datetime.datetime`  |
| `INTERVAL`  | `datetime.timedelta` |
| `VARCHAR`   | `str`                |
| `BINARY`    | `bytes`              |

### Semi-Structured Data Types

| TiDB Cloud Lake    | Python  |
| ----------- | ------- |
| `ARRAY`     | `list`  |
| `TUPLE`     | `tuple` |
| `MAP`       | `dict`  |
| `VARIANT`   | `str`   |
| `BITMAP`    | `str`   |
| `GEOMETRY`  | `str`   |
| `GEOGRAPHY` | `str`   |

Note: `VARIANT` is a json encoded string. Example:

```sql
CREATE TABLE example (
    data VARIANT
);
INSERT INTO example VALUES ('{"a": 1, "b": "hello"}');
```

```python
row = await conn.query_row("SELECT * FROM example limit 1;")
data = row.values()[0]
value = json.loads(data)
print(value)
```

`GEOMETRY` and `GEOGRAPHY` follow the current `geometry_output_format` setting. Text formats such as `GeoJSON` or `WKT` return `str`; binary formats such as `WKB` or `EWKB` return `bytes`.

For example:

```python
row = await conn.query_row(
    "settings(geometry_output_format='WKB') SELECT st_point(60, 37)"
)
assert isinstance(row.values()[0], bytes)
```

## APIs

### Exception Classes (PEP 249 Compliant)

The driver provides a complete set of exception classes that follow the PEP 249 standard for database interfaces:

```python
# Base exceptions
class Warning(Exception): ...


class Error(Exception): ...


# Interface errors
class InterfaceError(Error): ...


# Database errors
class DatabaseError(Error): ...


# Specific database error types
class DataError(DatabaseError): ...


class OperationalError(DatabaseError): ...


class IntegrityError(DatabaseError): ...


class InternalError(DatabaseError): ...


class ProgrammingError(DatabaseError): ...


class NotSupportedError(DatabaseError): ...
```

The exception class follows the SQLSTATE class of the error, as in psycopg: for example `42` (syntax error or access rule violation) raises `ProgrammingError`, `22` (data exception) `DataError`, and `08` (connection exception) `OperationalError`.

Every `tidbcloudlake_driver.Error` also has these attributes:

- `code`: the Databend error code, or `None` if the error did not come from the server.
- `sqlstate`: the SQLSTATE. Newer servers send it; for older ones the driver maps it from `code`. Errors raised by the driver use, for example, `08001` when the connection cannot be established and `22023` for an invalid argument.
- `query_id`: the ID of the query the error belongs to, or `None` if unknown. It is for looking the query up on the server; whether it is set does not say whether the request reached the server (an error raised before sending, such as an invalid argument, can name the ID the driver would have sent), so decide on retries by `sqlstate`.
- `attempts`: how many times the driver sent the failed request, including the first. Above 1 if it retried; it reaches the DSN's `retry_count` once the driver gave up retrying. `0` if no request was sent, such as for an invalid argument.

```python
try:
    conn.exec("SELECT * FROM missing")
except tidbcloudlake_driver.Error as e:
    print(e.code, e.sqlstate, e.query_id)  # 1025 42P01 ...
```

Note: `stream_load` and `load_file` support an optional `method` parameter, it accepts two string values:
- stage: Data is first uploaded to a temporary stage and then loaded. This is the default behavior.
- streaming: Data is directly streamed to the TiDB Cloud Lake server.

The wheel includes type hints for `tidbcloudlake_driver`. The signatures below use `Any` and `Sequence` from `typing`.

### AsyncLakeClient

```python
class AsyncLakeClient:
    def __init__(self, dsn: str): ...
    async def get_conn(self) -> AsyncLakeConnection: ...
```

### AsyncLakeConnection

```python
class AsyncLakeConnection:
    async def info(self) -> ConnectionInfo: ...
    async def version(self) -> str: ...
    async def close(self) -> None: ...
    def last_query_id(self) -> str | None: ...
    async def kill_query(self, query_id: str) -> None: ...
    def format_sql(self, sql: str, params: Any = None) -> str: ...
    async def exec(self, sql: str, params: Any = None) -> int: ...
    async def query_row(self, sql: str, params: Any = None) -> Row | None: ...
    async def query_all(self, sql: str, params: Any = None) -> list[Row]: ...
    async def query_iter(self, sql: str, params: Any = None) -> RowIterator: ...
    async def stream_load(
        self, sql: str, data: list[list[str]], method: str | None = None
    ) -> ServerStats: ...
    async def load_file(
        self, sql: str, fp: str, method: str | None = None
    ) -> ServerStats: ...
```

### BlockingLakeClient

```python
class BlockingLakeClient:
    def __init__(self, dsn: str): ...
    def get_conn(self) -> BlockingLakeConnection: ...
    def cursor(self) -> BlockingLakeCursor: ...
```

### BlockingLakeConnection

```python
class BlockingLakeConnection:
    def info(self) -> ConnectionInfo: ...
    def version(self) -> str: ...
    def close(self) -> None: ...
    def last_query_id(self) -> str | None: ...
    def kill_query(self, query_id: str) -> None: ...
    def format_sql(self, sql: str, params: Any = None) -> str: ...
    def exec(self, sql: str, params: Any = None) -> int: ...
    def query_row(self, sql: str, params: Any = None) -> Row | None: ...
    def query_all(self, sql: str, params: Any = None) -> list[Row]: ...
    def query_iter(self, sql: str, params: Any = None) -> RowIterator: ...
    def stream_load(
        self, sql: str, data: list[list[str]], method: str | None = None
    ) -> ServerStats: ...
    def load_file(
        self, sql: str, fp: str, method: str | None = None
    ) -> ServerStats: ...
```

`load_file` defaults to `stage`. To customize the file format, specify
`FILE_FORMAT` in the SQL statement instead of passing a `format_options` dict:

```python
conn.load_file(
    "INSERT INTO events FROM @_databend_load FILE_FORMAT=(TYPE=CSV, SKIP_HEADER=1)",
    "events.csv",
    method="stage",
)
```

### BlockingLakeCursor

```python
class BlockingLakeCursor:
    @property
    def description(
        self,
    ) -> (
        list[
            tuple[str, str, int | None, int | None, int | None, int | None, bool | None]
        ]
        | None
    ): ...
    @property
    def rowcount(self) -> int: ...
    @property
    def stats(self) -> ServerStats | None: ...
    def close(self) -> None: ...
    def execute(
        self,
        operation: str,
        params: Any = None,
        values: list[Any] | tuple[Any, ...] | None = None,
    ) -> int | None: ...
    def executemany(
        self, sql: str, seq_of_parameters: Sequence[list[Any] | tuple[Any, ...]]
    ) -> int | None: ...
    def fetchone(self) -> Row | None: ...
    def fetchmany(self, size: int = 1) -> list[Row]: ...
    def fetchall(self) -> list[Row]: ...

    # Optional DB API Extensions
    def next(self) -> Row: ...
    def __next__(self) -> Row: ...
    def __iter__(self) -> BlockingLakeCursor: ...
```

`cursor.rowcount` reports the number of rows written by a write statement, or
`-1` when the count is unknown or not applicable (including `SELECT`).
`cursor.stats` returns the latest server statistics observed by the cursor, or
`None` before stats arrive. Both reset when starting another operation.

### Row

```python
class Row:
    def values(self) -> tuple[Any, ...]: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Row: ...
    def __next__(self) -> Any: ...
    # The native Row exposes a method, not the usual instance dictionary.
    def __dict__(self) -> dict[str, Any]: ...
    def __getitem__(self, key: int | str) -> Any: ...
```

### RowIterator

```python
class RowIterator:
    def schema(self) -> Schema: ...
    def close(self) -> None: ...
    def __iter__(self) -> RowIterator: ...
    def __next__(self) -> Row: ...
    def __aiter__(self) -> RowIterator: ...
    async def __anext__(self) -> Row: ...
```

### Field

```python
class Field:
    @property
    def name(self) -> str: ...
    @property
    def data_type(self) -> str: ...
```

### Schema

```python
class Schema:
    def fields(self) -> list[Field]: ...
```

### ServerStats

```python
class ServerStats:
    @property
    def total_rows(self) -> int: ...
    @property
    def total_bytes(self) -> int: ...
    @property
    def read_rows(self) -> int: ...
    @property
    def read_bytes(self) -> int: ...
    @property
    def write_rows(self) -> int: ...
    @property
    def write_bytes(self) -> int: ...
    @property
    def spill_file_nums(self) -> int: ...
    @property
    def running_time_ms(self) -> float: ...
```

### ConnectionInfo

```python
class ConnectionInfo:
    @property
    def handler(self) -> str: ...
    @property
    def host(self) -> str: ...
    @property
    def port(self) -> int: ...
    @property
    def user(self) -> str: ...
    @property
    def database(self) -> str | None: ...
    @property
    def warehouse(self) -> str | None: ...
```

## Development

```
cd tests
make up
```

```shell
cd bindings/python
uv sync
source .venv/bin/activate
maturin develop --uv

behave tests/asyncio
behave tests/blocking
behave tests/cursor
```
