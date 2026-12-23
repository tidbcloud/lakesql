# tidbcloudlake-driver

TiDB Cloud Lake Node.js Client

[![image](https://img.shields.io/npm/v/tidbcloudlake-driver.svg)](https://www.npmjs.com/package/tidbcloudlake-driver)
![License](https://img.shields.io/npm/l/tidbcloudlake-driver.svg)
[![image](https://img.shields.io/npm/types/tidbcloudlake-driver.svg)](https://www.npmjs.com/package/tidbcloudlake-driver)

## Usage

```javascript
const { Client } = require("tidbcloudlake-driver");

const client = new Client("lake://root:root@localhost:8000/?sslmode=disable");
const conn = await client.getConn();

await conn.exec(`CREATE TABLE test (
	i64 Int64,
	u64 UInt64,
	f64 Float64,
	s   String,
	s2  String,
	d   Date,
	t   DateTime
);`);

// get rows of value array
const rows = await conn.queryIter("SELECT * FROM test");
let row = await rows.next();
while (row) {
  console.log(row.values());
  row = await rows.next();
}

// get rows of map
const rows = await conn.queryIter("SELECT * FROM test");
let row = await rows.next();
while (row) {
  console.log(row.data());
  row = await rows.next();
}

// iter rows
const rows = await conn.queryIter("SELECT * FROM test");
for await (const row of rows) {
  console.log(row.values());
}

// pipe rows
import { Transform } from "node:stream";
import { finished, pipeline } from "node:stream/promises";

const rows = await conn.queryIter("SELECT * FROM test");
const stream = rows.stream();
const transformer = new Transform({
  readableObjectMode: true,
  writableObjectMode: true,
  transform(row, _, callback) {
    console.log(row.data());
  },
});
await pipeline(stream, transformer);
await finished(stream);

await conn.close();
```

### Date parameters

Positional and named `Date` parameters bind as UTC timestamps with an explicit
`+00:00` offset and millisecond precision. Invalid dates are rejected. For a
calendar date, a wall clock, or an original offset not stored by JavaScript
`Date`, pass a string instead. Strings are not reformatted.

### Parameter validation

For SQL the driver can parse, missing, unused or mixed parameters raise
SQLSTATE `22023` before submission, even with server-side binding enabled.
Pass only the keys referenced by the statement and use one placeholder style
per query. For example, use `queryRow("SELECT :id", { id: 1 })` rather than
passing an object with extra keys. Omit parameters for SQL without placeholders.

### First row and non-finite numbers

`queryRow()` returns the first row or `null` for an empty result. It releases
remaining pages, so consume the full result to observe errors on later pages.
Non-finite numbers bind as the strings `NaN`, `inf` and `-inf`, not SQL `NULL`.
Use `SELECT ?::DOUBLE` to request a floating-point result.

### 64-bit integers

**Breaking change:** `BIGINT` values are returned as `BigInt`, like
`BIGINT UNSIGNED`, so values beyond `Number.MAX_SAFE_INTEGER` are no longer
rounded. Use BigInt arithmetic, or `Number(value)` when the value is known to be
small. This also applies inside arrays, maps and tuples.

`BigInt` parameters bind exactly. Values outside the 64-bit range up to 128 bits
bind as decimal text, so insert them into a `DECIMAL` column or cast them.
Larger values are rejected.

### Query ID tracking

On a REST connection, `conn.lastQueryId()` is synchronous. Once the driver
starts submitting a query, it returns the generated ID without waiting for the
first response. A decoded first response can replace that ID, even when the SQL
fails. If the driver knows the request was never sent, it restores the previous
ID unless another query has already updated it.

The value is shared by all queries on the connection. A concurrent query can
change it. It is `null` before the first query.

Use `await conn.killQuery(queryId)` to cancel a running REST query. If this
connection is tracking the query, the driver uses its original HTTP query
session. A query-not-found response before registration is retried for up to
`wait_time_secs` plus two seconds.

To cancel from another connection, pass the same ID to `other.killQuery(queryId)`.
This uses `KILL QUERY` (server v1.2.966-nightly or newer) and leaves `other`'s
transaction and `lastQueryId()` unchanged. The server lets users cancel their
own queries and requires global `SUPER` to cancel another user's query. Error
`1053` means no running query was found; `1063` means permission denied.

### Errors

A failed call rejects with an `Error` (typed as `LakeError`) that has:

- `code`: the SQLSTATE, the same value as `sqlState`, as in node-postgres.
  In 0.34.x and earlier it was always `"GenericFailure"`.
- `errorCode`: the Databend error code, if the server reported the error.
- `sqlState`: the SQLSTATE. Newer servers send it; for older ones the driver
  maps it from `errorCode`. Errors raised by the driver use, for example,
  `08001` when the connection cannot be established and `22023` for an
  invalid argument.
- `queryId`: the ID of the query the error belongs to, if known. It is for
  looking the query up on the server; whether it is set does not say whether
  the request reached the server (an error raised before sending, such as an
  invalid argument, can name the ID the driver would have sent), so decide
  on retries by `code`.
- `attempts`: how many times the driver sent the failed request, including
  the first. Above 1 if it retried; it reaches the DSN's `retry_count` once
  the driver gave up retrying. `0` if no
  request was sent, such as for an invalid argument.

`RowIterator.next()` and `RowIteratorExt.next()` resolve to such an `Error`
instead of rejecting.

```javascript
try {
  await conn.exec("SELECT * FROM missing");
} catch (err) {
  console.log(err.code, err.errorCode, err.queryId); // 42P01 1025 ...
}
```

## Type Mapping

[TiDB Cloud Lake Types](https://docs.tidbcloud.com/)

### General Data Types

| TiDB Cloud Lake | Node.js   |
| --------------- | --------- |
| `BOOLEAN`       | `Boolean` |
| `TINYINT`       | `Number`  |
| `SMALLINT`      | `Number`  |
| `INT`           | `Number`  |
| `BIGINT`        | `BigInt`  |
| `FLOAT`         | `Number`  |
| `DOUBLE`        | `Number`  |
| `DECIMAL`       | `String`  |
| `DATE`          | `Date`    |
| `TIMESTAMP`     | `Date`    |
| `TIMESTAMP_TZ`  | `Date`    |
| `VARCHAR`       | `String`  |
| `BINARY`        | `Buffer`  |

### Semi-Structured Data Types

| TiDB Cloud Lake | Node.js           |
| --------------- | ----------------- |
| `ARRAY`         | `Array`           |
| `TUPLE`         | `Array`           |
| `MAP`           | `Object`          |
| `VARIANT`       | `String / Object` |
| `BITMAP`        | `String`          |
| `GEOMETRY`      | `String`          |
| `GEOGRAPHY`     | `String`          |

Note: `VARIANT` is a json encoded string. Example:

```sql
CREATE TABLE example (
    data VARIANT
);
INSERT INTO example VALUES ('{"a": 1, "b": "hello"}');
```

```javascript
const row = await conn.queryRow("SELECT * FROM example limit 1;");
const data = row.values()[0];
const value = JSON.parse(data);
console.log(value);
```

`GEOMETRY` and `GEOGRAPHY` follow the current `geometry_output_format` setting. Text formats such as `GeoJSON` or `WKT` return `String`; binary formats such as `WKB` or `EWKB` return `Buffer`.

For example:

```javascript
const row = await conn.queryRow(
  "settings(geometry_output_format='WKB') SELECT st_point(60, 37)",
);
console.log(Buffer.isBuffer(row.values()[0]));
```

We also provide a helper function to convert `VARIANT` to `Object`:

```javascript
const row = await conn.queryRow("SELECT * FROM example limit 1;");
row.setOpts({ variantAsObject: true });
console.log(row.data());
```

Parameter binding

```javascript
const row = await this.conn.queryRow(
  "SELECT $1, $2, $3, $4",
  (params = [3, false, 4, "55"]),
);
const row = await this.conn.queryRow(
  "SELECT :a, :b, :c, :d",
  (params = { a: 3, b: false, c: 4, d: "55" }),
);
const row = await this.conn.queryRow("SELECT ?, ?, ?, ?", [3, false, 4, "55"]);
```

## Development

```shell
cd bindings/nodejs
pnpm install
pnpm run build:debug
pnpm run test
```

Set `RUST_TARGET` when cross-compiling. The build regenerates `generated.js` and
`native.d.ts` from the Rust bindings. Commit changes to `native.d.ts` after
rebuilding instead of editing it by hand.

`index.d.ts` is the public type entry point. It reuses the generated declarations
and adds types for methods implemented in `index.js`. Changes to methods already
exported by Rust flow through automatically. When a new `#[napi]` struct or enum
is intended to be public, re-export it in `index.d.ts` and add an import from the
public entry point to `tests/types/basic.ts`. Use `export type` for type-only
names; runtime values must also be exported from `index.js`.

Run `pnpm run test:types` to check the public types without building Rust or
connecting to a database.
