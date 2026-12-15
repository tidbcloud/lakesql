# Copyright 2025 TiDB Cloud
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import asyncio
import os
import gc
import re
import time
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from datetime import datetime, date, timedelta, timezone
from decimal import Decimal

from behave import given, when, then
import unittest

tc = unittest.TestCase()

os.environ["LAKE_DRIVER_HEARTBEAT_INTERVAL_SECONDS"] = "1"
os.environ["RUST_LOG"] = "warn,tidbcloudlake_driver=debug,tidbcloudlake_client=debug"
import tidbcloudlake_driver

NOW = int(time.time())

POINT_GEOJSON = '{"type": "Point", "coordinates": [60,37]}'
POINT_WKT = "POINT(60 37)"
POINT_WKB = bytes.fromhex("01010000000000000000004E400000000000804240")

default_tzinfo = timezone.utc


def _get_version(name):
    version = os.getenv(name)
    return tuple(map(int, version.split("."))) if version else (100, 0, 0)


def get_db_version():
    """Read the server version on demand."""
    return _get_version("DB_VERSION")


def get_driver_version():
    """Read the driver version on demand."""
    return _get_version("DRIVER_VERSION")


@given("A new Lake Driver Client")
async def _(context):
    dsn = os.getenv(
        "TEST_LAKE_DSN",
        "lake://root:root@localhost:8000/?sslmode=disable&presign_allow_private=true",
    )
    if os.getenv("QUERY_RESULT_FORMAT") == "arrow":
        dsn += "&query_result_format=arrow"
    client = tidbcloudlake_driver.AsyncLakeClient(dsn)
    context.conn = await client.get_conn()
    context.client = client
    context.dsn = dsn


@when("Create a test table")
async def _(context):
    await context.conn.exec("DROP TABLE IF EXISTS test")
    await context.conn.exec(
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


@then("Select string {input} should be equal to {output}")
async def _(context, input, output):
    row = await context.conn.query_row("SELECT ?", input)
    value = row.values()[0]
    assert output == value, f"output: {output}"


@then("Select params binding")
async def _(context):
    # Test with positional parameters
    row = await context.conn.query_row("SELECT ?, ?, ?, ?", (3, False, 4, "55"))
    assert row.values() == (3, False, 4, "55"), f"output: {row.values()}"

    # Test with named parameters
    row = await context.conn.query_row(
        "SELECT :a, :b, :c, :d", {"a": 3, "b": False, "c": 4, "d": "55"}
    )
    assert row.values() == (3, False, 4, "55"), f"output: {row.values()}"

    # Test with positional parameters again
    row = await context.conn.query_row("SELECT ?, ?, ?, ?", (3, False, 4, "55"))
    assert row.values() == (3, False, 4, "55"), f"output: {row.values()}"


@then("Select types should be expected native types")
async def _(context):
    # Binary
    row = await context.conn.query_row("select to_binary(?)", "xyz")
    assert row.values() == (b"xyz",), f"Binary: {row.values()}"

    # Array
    row = await context.conn.query_row("select to_binary(?)", ["xyz"])
    assert row.values() == (b"xyz",), f"Binary: {row.values()}"

    # Tuple
    row = await context.conn.query_row("select to_binary(?)", params=("xyz"))
    assert row.values() == (b"xyz",), f"Binary: {row.values()}"

    # Interval
    row = await context.conn.query_row("select to_interval('1 hours')")
    assert row.values() == (timedelta(hours=1),), f"Interval: {row.values()}"

    # Decimal
    row = await context.conn.query_row("SELECT 15.7563::Decimal(8,4), 2.0+3.0")
    assert row.values() == (
        Decimal("15.7563"),
        Decimal("5.0"),
    ), f"Decimal: {row.values()}"

    # Array
    row = await context.conn.query_row("select [10::Decimal(15,2), 1.1+2.3]")
    assert row.values() == ([Decimal("10.00"), Decimal("3.40")],), (
        f"Array: {row.values()}"
    )

    # Map
    row = await context.conn.query_row("select {'xx':to_date('2020-01-01')}")
    assert row.values() == ({"xx": date(2020, 1, 1)},), f"Map: {row.values()}"

    # Tuple
    row = await context.conn.query_row(
        "select (10, '20', to_datetime('2024-04-16 12:34:56.789'))"
    )
    assert row.values() == (
        (
            10,
            "20",
            datetime(2024, 4, 16, 12, 34, 56, 789000, tzinfo=default_tzinfo),
        ),
    ), f"Tuple: {row.values()}"

    row = await context.conn.query_row("SELECT st_point(60,37)")
    assert row.values()[0] == POINT_GEOJSON, f"geography: {row.values()}"

    row = await context.conn.query_row(
        "settings(geometry_output_format='WKT') SELECT st_point(60,37)"
    )
    assert row.values()[0] == POINT_WKT, f"geography: {row.values()}"

    row = await context.conn.query_row(
        "settings(geometry_output_format='WKB') SELECT st_point(60,37)"
    )
    assert row.values()[0] == POINT_WKB, f"geography: {row.values()}"


@then("Select numbers should iterate all rows")
async def _(context):
    rows = await context.conn.query_iter("SELECT number FROM numbers(5)")
    ret = [row.values()[0] for row in rows]
    expected = [0, 1, 2, 3, 4]
    assert ret == expected, f"ret: {ret}"


@then("Insert and Select should be equal")
async def _(context):
    await context.conn.exec(
        r"""
        INSERT INTO test VALUES
            (-1, 1, 1.0, '\'', NULL, '2011-03-06', '2011-03-06 06:20:00'),
            (-2, 2, 2.0, '"', '', '2012-05-31', '2012-05-31 11:20:00'),
            (-3, 3, 3.0, '\\', 'NULL', '2016-04-04', '2016-04-04 11:30:00')
        """
    )
    rows = await context.conn.query_iter("SELECT * FROM test")
    ret = [row.values() for row in rows]
    expected = [
        (
            -1,
            1,
            1.0,
            "'",
            None,
            date(2011, 3, 6),
            datetime(2011, 3, 6, 6, 20, tzinfo=default_tzinfo),
        ),
        (
            -2,
            2,
            2.0,
            '"',
            "",
            date(2012, 5, 31),
            datetime(2012, 5, 31, 11, 20, tzinfo=default_tzinfo),
        ),
        (
            -3,
            3,
            3.0,
            "\\",
            "NULL",
            date(2016, 4, 4),
            datetime(2016, 4, 4, 11, 30, tzinfo=default_tzinfo),
        ),
    ]
    assert ret == expected, f"ret: {ret}"


@then("Stream load and Select should be equal")
async def _(context):
    await context.conn.exec("DROP TABLE IF EXISTS test")
    await context.conn.exec(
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
    values = [
        ["-1", "1", "1.0", "'", "\\N", "2011-03-06", "2011-03-06T06:20:00Z"],
        ["-2", "2", "2.0", '"', "", "2012-05-31", "2012-05-31T11:20:00Z"],
        ["-3", "3", "3.0", "\\", "NULL", "2016-04-04", "2016-04-04T11:30:00Z"],
    ]
    progress = await context.conn.stream_load("INSERT INTO test VALUES", values)
    assert progress.write_rows == 3, f"progress.write_rows: {progress.write_rows}"

    rows = await context.conn.query_iter("SELECT * FROM test")
    ret = [row.values() for row in rows]
    expected = [
        (
            -1,
            1,
            1.0,
            "'",
            None,
            date(2011, 3, 6),
            datetime(2011, 3, 6, 6, 20, tzinfo=default_tzinfo),
        ),
        (
            -2,
            2,
            2.0,
            '"',
            None,
            date(2012, 5, 31),
            datetime(2012, 5, 31, 11, 20, tzinfo=default_tzinfo),
        ),
        (
            -3,
            3,
            3.0,
            "\\",
            "NULL",
            date(2016, 4, 4),
            datetime(2016, 4, 4, 11, 30, tzinfo=default_tzinfo),
        ),
    ]
    assert ret == expected, f"ret: {ret}"


async def test_load_file(context, load_method):
    await context.conn.exec("CREATE OR REPLACE DATABASE db1")
    await context.conn.exec("use db1")

    await context.conn.exec(
        """
        CREATE OR REPLACE TABLE test1 (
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
    csv_path = os.path.join(os.path.dirname(__file__), "..", "..", "data", "test.csv")
    progress = await context.conn.load_file(
        "INSERT INTO test1 VALUES from @_databend_load file_format = (type=csv)",
        csv_path,
        load_method,
    )
    assert progress.write_rows == 3, (
        f"{load_method} progress.write_rows: {progress.write_rows}"
    )

    rows = await context.conn.query_iter("SELECT * FROM test1")
    ret = [row.values() for row in rows]

    expected = [
        (
            -1,
            1,
            1.0,
            "'",
            None,
            date(2011, 3, 6),
            datetime(2011, 3, 6, 6, 20, tzinfo=default_tzinfo),
        ),
        (
            -2,
            2,
            2.0,
            '"',
            "",
            date(2012, 5, 31),
            datetime(2012, 5, 31, 11, 20, tzinfo=default_tzinfo),
        ),
        (
            -3,
            3,
            3.0,
            "\\",
            "NULL",
            date(2016, 4, 4),
            datetime(2016, 4, 4, 11, 30, tzinfo=default_tzinfo),
        ),
    ]
    tc.assertEqual(ret, expected, load_method)


@then("Load file with Stage and Select should be equal")
async def _(context):
    await test_load_file(context, "stage")


@then("Load file with Streaming and Select should be equal")
async def _(context):
    await test_load_file(context, "streaming")


@then("Temp table is cleaned up when conn is dropped")
async def _(context):
    await test_temp_table(context, 1)
    await test_temp_table(context, 0)


async def test_temp_table(context, by_close):
    conn = await context.client.get_conn()

    db_name = f"temp_table_async_io_{by_close}_{NOW}"
    await conn.exec(f"create or replace database {db_name}")
    await conn.exec(f"use {db_name}")

    for i in range(10):
        await conn.exec(f"create or replace temp table temp_{i}(a int)")
        await conn.exec(f"INSERT INTO temp_{i} VALUES (1),({i})")
        rows = await conn.query_iter(f"SELECT * FROM temp_{i}")
        ret = [row.values() for row in rows]
        expected = [(1,), (i,)]
        assert ret == expected, f"ret: {ret}"

    await conn.exec("DROP TABLE temp_1")

    sql = f"SELECT COUNT(*) FROM system.temporary_tables where database = '{db_name}'"
    # use conn which is stickied to the node
    rows = await conn.query_iter(sql)
    temp_table_count = list(rows)[0].values()[0]
    assert temp_table_count == 9, f"temp_table_count before close = {temp_table_count}"

    if by_close:
        await conn.close()
    else:
        del conn
        gc.collect()
        time.sleep(1)

    # check 3 nodes behind nginx
    for _ in range(3):
        rows = await context.conn.query_iter(sql)
        temp_table_count = list(rows)[0].values()[0]
        assert temp_table_count == 0, (
            f"temp_table_count after close = {temp_table_count}, by_close={by_close}"
        )


@then("last_query_id should return query ID after execution")
async def _(context):
    # Initially no query ID
    assert context.conn.last_query_id() is None, "Initially should have no query ID"

    # Execute a query
    await context.conn.query_row("SELECT 1")

    # Should have a query ID now
    query_id1 = context.conn.last_query_id()
    assert query_id1 is not None, "Should have a query ID after query execution"
    assert isinstance(query_id1, str), "Query ID should be a string"
    assert len(query_id1) > 0, "Query ID should not be empty"

    # Execute another query
    await context.conn.query_row("SELECT 2")

    # Should have a different query ID
    query_id2 = context.conn.last_query_id()
    assert query_id2 is not None, "Should have a query ID after second query execution"
    assert isinstance(query_id2, str), "Query ID should be a string"
    assert query_id1 != query_id2, "Query IDs should be different"

    # Test with queryIter
    rows = await context.conn.query_iter("SELECT number FROM numbers(3)")
    list(rows)  # Consume the iterator
    query_id3 = context.conn.last_query_id()
    assert query_id3 is not None, "Should have a query ID after queryIter execution"
    assert query_id2 != query_id3, "Query IDs should be different"

    # Test with exec
    await context.conn.exec("SELECT 42")
    query_id4 = context.conn.last_query_id()
    assert query_id4 is not None, "Should have a query ID after exec execution"
    assert query_id3 != query_id4, "Query IDs should be different"


@then("SQL error should report code, SQLSTATE and query ID")
async def _(context):
    try:
        await context.conn.exec("SELECT * FROM missing_table_for_error_attributes")
    except tidbcloudlake_driver.Error as err:
        assert err.code == 1025, err
        assert err.sqlstate == "42P01", err
        assert err.query_id, err
        assert err.attempts == 1, err
        assert isinstance(err, tidbcloudlake_driver.ProgrammingError), err
    else:
        raise AssertionError("expected an unknown table error")


@then("killQuery should return error for non-existent query ID")
async def _(context):
    # Test API signature
    assert hasattr(context.conn, "kill_query"), "kill_query should be a method"
    assert callable(getattr(context.conn, "kill_query")), (
        "kill_query should be callable"
    )

    # Test killing non-existent query with valid UUID format
    non_existent_query_id = "12345678-1234-1234-1234-123456789012"

    try:
        await context.conn.kill_query(non_existent_query_id)
        assert False, (
            "kill_query should have raised an exception for non-existent query ID"
        )
    except Exception as err:
        # Should get an error for non-existent query
        assert isinstance(err, Exception), "Should raise an Exception"
        assert isinstance(err.args[0], str) and len(err.args[0]) > 0, (
            "Should return meaningful error message"
        )
        print(f"Expected error for non-existent query: {err}")


@then("killQuery from another connection should cancel the query")
async def _(context):
    server_version = await context.conn.version()
    server = re.search(r"v(\d+)\.(\d+)\.(\d+)", server_version)
    if server is None or tuple(map(int, server.groups())) < (1, 2, 966):
        assert os.getenv("LAKESQL_REQUIRE_CROSS_CONNECTION_KILL") != "1", (
            f"Expected a server with KILL QUERY support, got {server_version}"
        )
        print("SKIP: server does not support cross-connection cancellation")
        return

    url = urlsplit(context.dsn)
    params = dict(parse_qsl(url.query, keep_blank_values=True))
    params["wait_time_secs"] = "1"
    dsn = urlunsplit(url._replace(query=urlencode(params)))
    target = await tidbcloudlake_driver.AsyncLakeClient(dsn).get_conn()
    try:
        rows = await target.query_iter("SELECT sleep(30)")
        try:
            query_id = target.last_query_id()
            assert query_id, "expected the sleeping query's server-side ID"
            other = await context.client.get_conn()
            try:
                await other.kill_query(query_id)
                assert other.last_query_id() is None, (
                    "KILL must not change last_query_id"
                )
                with tc.assertRaisesRegex(Exception, r"(?i)\[1043\].*(cancel|abort)"):
                    await asyncio.wait_for(rows.__anext__(), timeout=10)
            finally:
                await other.close()
        finally:
            rows.close()
    finally:
        await target.close()


@then("Query should not timeout")
async def _(context):
    dsn = os.getenv(
        "TEST_LAKE_DSN",
        "lake://root:@localhost:8000/?sslmode=disable&wait_time_secs=3",
    )
    client = tidbcloudlake_driver.AsyncLakeClient(dsn)

    N = 10000
    conn = await client.get_conn()
    await conn.exec("set http_handler_result_timeout_secs=3")

    sql = "select * from numbers(1000000000)"
    rows = await conn.query_iter(sql)
    for i in range(N):
        assert await rows.__anext__() is not None
    time.sleep(10)
    for i in range(N * 10):
        assert await rows.__anext__() is not None


@then("Drop result set should close it")
async def _(context):
    db_name = "drop_result_set_conn"
    n = (1 << 50) + 1
    conn = await context.client.get_conn()
    await conn.exec(f"create or replace database {db_name}")
    await conn.exec(f"use {db_name}")
    sql = f"select * from numbers({n})"
    rows = await conn.query_iter(sql)
    assert await rows.__anext__() is not None
    time.sleep(1)
    sql = f"select count(1) from system.processes where database ='{db_name}'"
    assert (await context.conn.query_row(sql))[0] == 1

    rows.close()
    del rows
    gc.collect()
    time.sleep(1)
    n = (await context.conn.query_row(sql))[0]
    assert n == 0, n
