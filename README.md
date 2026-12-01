# YDB Python DBAPI

## Introduction

Python DBAPI to `YDB`, which provides both sync and async drivers and complies with [PEP249](https://www.python.org/dev/peps/pep-0249/).

## Installation

```shell
pip install ydb-dbapi
```

## Usage

To establish a new DBAPI connection you should provide `host`, `port` and `database`:

```python
import ydb_dbapi

connection = ydb_dbapi.connect(
    host="localhost", port="2136", database="/local"
)  # sync connection

async_connection = await ydb_dbapi.async_connect(
    host="localhost", port="2136", database="/local"
)  # async connection
```

For TLS connections, pass PEM certificate contents as `bytes` through
`root_certificates`, or use `root_certificates_path` to load them from a file.
Shared session pools must match the connection API: `ydb.QuerySessionPool`
for `connect()` and `ydb.aio.QuerySessionPool` for `async_connect()`.
Closing a connection also makes its existing cursors unusable. A pool
supplied by the caller remains available to other connections.
Calling `begin()` again before committing or rolling back an interactive
transaction raises `ProgrammingError`; the first transaction stays active.

Usage of connection:

```python
with connection.cursor() as cursor:
    cursor.execute("SELECT id, val FROM table")

    row = cursor.fetchone()
    rows = cursor.fetchmany(size=5)
    rows = cursor.fetchall()
```

Usage of async connection:

```python
async with async_connection.cursor() as cursor:
    await cursor.execute("SELECT id, val FROM table")

    row = cursor.fetchone()
    rows = cursor.fetchmany(size=5)
    rows = cursor.fetchall()
```

For `AsyncCursor`, `execute()` and `execute_scheme()` are awaited, while
`fetch*()` and `close()` are synchronous.

## Stream cursors (server-side cursor)

By default `execute()` fetches and buffers all result sets immediately.
With `cursor(stream_results=True)`, `execute()` reads the first result
set and `fetch*()` reads the rest on demand. Use `fetchone()` or
`fetchmany()` to process a large result incrementally. `fetchall()` still
collects all remaining rows in a list.

Sync:

```python
with connection.cursor(stream_results=True) as cursor:
    cursor.execute("SELECT id, val FROM table")

    while True:
        row = cursor.fetchone()
        if row is None:
            break
        print(row)
```

Async:

```python
async with async_connection.cursor(stream_results=True) as cursor:
    await cursor.execute("SELECT id, val FROM table")

    while batch := await cursor.fetchmany(100):
        for row in batch:
            print(row)
```

`AsyncStreamCursor` differs from the buffered `AsyncCursor`: `execute()`,
`fetch*()` and `close()` must all be awaited.

Notes:
- Several result sets are consumed automatically one after another;
  `fetchone()` returns `None` only after the last row of the last result
  set. `nextset()` is not supported (always returns `False`).
- `rowcount` stays `-1` while the stream is open. After the stream is
  exhausted or the cursor is closed it reports the number of rows in the
  result sets that were loaded from the server; result sets that were
  never loaded are not counted.
- Do not call `execute()` again while the previous stream is still being
  consumed: it raises `ProgrammingError`. Fetch to the end or close the
  cursor first.
- In an interactive transaction only one stream cursor may be active at a
  time: `begin()`, `commit()`, `rollback()` and executing another query while a
  stream cursor is still streaming raise `ProgrammingError`.
- Always close or fully drain the cursor; `with` and `async with` do this
  automatically on exit. Outside an interactive transaction, closing an
  unread stream cancels it and releases its session. In an interactive
  transaction, closing drains the stream; the transaction keeps its session
  until commit or rollback. Cancelling an async read invalidates that
  transaction.
- `pyformat=True` and query parameters work the same way as for buffered
  cursors.
- For connection pools and SQLAlchemy dialects call
  `connection.close_streams()` (or `await
  async_connection.close_streams()`) before returning a connection to the
  pool. It closes every still-active stream cursor; even if one of them
  fails, the rest are closed and the first error is re-raised afterwards.
  Async cancellation also propagates after the remaining cursors are closed.

## Query parameters

### Standard mode (`pyformat=True`)

Pass `pyformat=True` to `connect()` to enable familiar Python DB-API
parameter syntax such as `%(name)s` and `%s`. This mode is opt-in: the
default connection mode (`pyformat=False`) uses YDB-style `$name`
placeholders instead, so `%(name)s` and `%s` do not work unless
`pyformat=True` is set explicitly. The driver will convert placeholders
and infer YDB types from Python values automatically. The same conversion
applies to `execute_scheme()`. For compatibility, `execute_scheme()` also
accepts native YDB queries with an empty mapping or a mapping of
`$`-prefixed parameter names on a `pyformat=True` connection. The YQL
and bindings pass through unchanged.

**Named parameters** — `%(name)s` with a `dict`:

```python
connection = ydb_dbapi.connect(
    host="localhost",
    port="2136",
    database="/local",
    pyformat=True,
)

with connection.cursor() as cursor:
    cursor.execute(
        "SELECT * FROM users WHERE id = %(id)s AND active = %(active)s",
        {"id": 42, "active": True},
    )
```

**Positional parameters** — `%s` with a `list` or `tuple`:

```python
with connection.cursor() as cursor:
    cursor.execute(
        "INSERT INTO users (id, name, score) VALUES (%s, %s, %s)",
        [1, "Alice", 9.8],
    )
```

Use `%%` to insert a literal `%` character in the query.

The driver validates `pyformat` placeholders before executing the query:
- do not mix named `%(name)s` and positional `%s` placeholders in one query;
- named placeholders require a `dict` with bare keys like `{"id": 1}`;
- positional placeholders require a `list` or `tuple`;
- missing or extra parameters raise `ProgrammingError`;
- keys starting with `$` are not allowed in `pyformat=True` mode;
- integers must fit signed 64-bit `Int64`; out-of-range values raise
  `DataError` (use `ydb.TypedValue` with `Uint64` for larger unsigned values).

**Automatic type mapping:**

| Python type        | YDB type    |
|--------------------|-------------|
| `bool`             | `Bool`      |
| `int`              | `Int64`     |
| `float`            | `Double`    |
| `str`              | `Utf8`      |
| `bytes`            | `String`    |
| `datetime.datetime`| `Timestamp` |
| `datetime.date`    | `Date`      |
| `datetime.timedelta`| `Interval` |
| `decimal.Decimal`  | `Decimal(22, 9)` |
| `None`             | `NULL` (passed as-is) |

**Explicit types with `ydb.TypedValue`:**

When automatic inference is not suitable (e.g. you need `Int32` instead of
`Int64`, or `Json`), wrap the value in `ydb.TypedValue` — it will be passed
through unchanged:

```python
import ydb

with connection.cursor() as cursor:
    cursor.execute(
        "INSERT INTO events (id, payload) VALUES (%(id)s, %(payload)s)",
        {
            "id": ydb.TypedValue(99, ydb.PrimitiveType.Int32),
            "payload": ydb.TypedValue(
                '{"key": "value"}', ydb.PrimitiveType.Json
            ),
        },
    )
```

If the driver cannot infer a YDB type for a Python value, it raises
`TypeError`. Use `ydb.TypedValue` for such values or when you need an explicit
YDB type.

### Native YDB mode (default, deprecated)

> **Deprecated.** Native YDB mode is the current default for backwards
> compatibility, but it will be removed in a future release. Migrate to
> `pyformat=True` at your earliest convenience.

By default (`pyformat=False`) the driver passes the query and parameters
directly to the YDB SDK without any transformation.
Passing a `list` or `tuple` in native mode raises `ProgrammingError`.
Use `pyformat=True` with `execute()` for positional parameters.

Use `$name` placeholders in the query and supply a `dict` with
`$`-prefixed keys:

```python
connection = ydb_dbapi.connect(
    host="localhost",
    port="2136",
    database="/local",
)

with connection.cursor() as cursor:
    cursor.execute(
        "SELECT * FROM users WHERE id = $id",
        {"$id": ydb.TypedValue(42, ydb.PrimitiveType.Int64)},
    )
```
