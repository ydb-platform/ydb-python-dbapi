from __future__ import annotations

from collections.abc import AsyncIterator
from collections.abc import Awaitable
from functools import partial
from itertools import chain
from itertools import repeat
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest
import ydb
import ydb_dbapi as dbapi


async def run(result: Awaitable[None] | None) -> None:
    if result is not None:
        await result


@pytest.fixture(params=[False, True], ids=["sync", "async"])
async def connection(
    request: pytest.FixtureRequest,
) -> AsyncIterator[dbapi.Connection | dbapi.AsyncConnection]:
    # Let the SDK build real ExecuteQueryRequests and handle retries.
    # Only session checkout and the transport are simulated.
    sdk = ydb.aio if request.param else ydb
    mock = AsyncMock if request.param else MagicMock
    driver = mock()
    driver._driver_config = None
    driver.return_value = MagicMock() if request.param else iter(())
    pool = sdk.QuerySessionPool(driver)
    session = Mock(session_id="test-session")
    session.transaction.side_effect = partial(
        sdk.QueryTxContext, driver, session
    )
    pool.acquire = mock(return_value=session)
    pool.release = mock()

    if request.param:
        async with pool:
            yield dbapi.AsyncConnection(ydb_session_pool=pool)
    else:
        with pool:
            yield dbapi.Connection(ydb_session_pool=pool)


@pytest.mark.parametrize("in_transaction", [False, True])
@pytest.mark.parametrize("pyformat", [False, True])
async def test_query_requests(
    connection: dbapi.Connection | dbapi.AsyncConnection,
    in_transaction: bool,
    pyformat: bool,
) -> None:
    connection.pyformat = pyformat
    cursor = connection.cursor()
    driver = connection._driver
    if in_transaction:
        connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
        await run(connection.begin())
    else:
        driver.side_effect = chain(
            [ydb.Aborted("retry")], repeat(driver.return_value)
        )

    if pyformat:
        query, batch = "SELECT %(id)s", [{"id": 1}, {"id": 2}]
    else:
        query = "SELECT $id"
        batch = [{"$id": (i, ydb.PrimitiveType.Int64)} for i in (1, 2)]

    await run(cursor.executemany(query, batch, pool_id="reports"))
    await run(cursor.execute("SELECT 3", pool_id="analytics"))
    await run(cursor.execute("SELECT 4"))
    await run(cursor.execute("SELECT 5", pool_id=None))
    await run(cursor.executemany(query, [], pool_id="unused"))

    requests = [call.args[0] for call in driver.call_args_list]
    ids = [1, 2] if in_transaction else [1, 1, 2]
    assert [r.pool_id for r in requests] == [
        *(["reports"] * len(ids)),
        "analytics",
        "",
        "",
    ]
    assert all(r.tx_control.commit_tx != in_transaction for r in requests)
    assert [
        r.parameters["$id"].value.int64_value for r in requests[:-3]
    ] == ids
    assert all(r.query_content.text == "SELECT $id" for r in requests[:-3])


async def check_invalid_pool_id(
    cursor: dbapi.Cursor | dbapi.AsyncCursor, pool_id: Any
) -> None:
    with pytest.raises(dbapi.ProgrammingError, match="pool_id"):
        await run(cursor.execute("SELECT 1", pool_id=pool_id))
    with pytest.raises(dbapi.ProgrammingError, match="pool_id"):
        await run(cursor.executemany("SELECT 1", [], pool_id=pool_id))
    with pytest.raises(dbapi.ProgrammingError, match="pool_id"):
        await run(cursor.executemany("SELECT 1", [{}], pool_id=pool_id))


@pytest.mark.parametrize("pool_id", ["", " \t", 0, False, b"pool", "p\udc80"])
async def test_invalid_pool_id(
    connection: dbapi.Connection | dbapi.AsyncConnection, pool_id: Any
) -> None:
    cursor = connection.cursor()
    await check_invalid_pool_id(cursor, pool_id)
    connection._driver.assert_not_called()
    connection._session_pool.acquire.assert_not_called()

    await run(cursor.execute("SELECT 2"))
    connection._driver.assert_called_once()
    assert connection._driver.call_args.args[0].pool_id == ""


async def test_invalid_pool_id_preserves_transaction(
    connection: dbapi.Connection | dbapi.AsyncConnection,
) -> None:
    connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
    await run(connection.begin())
    cursor = connection.cursor()
    tx = connection._tx_context
    with patch.object(tx, "execute", wraps=tx.execute) as execute:
        await check_invalid_pool_id(cursor, "p\udc80")
        execute.assert_not_called()

        await run(cursor.execute("SELECT 2"))
        execute.assert_called_once()
        assert execute.call_args.kwargs["commit_tx"] is False
        assert "pool_id" not in execute.call_args.kwargs


@pytest.mark.parametrize("in_transaction", [False, True])
async def test_default_routing_preserves_sdk_call(
    connection: dbapi.Connection | dbapi.AsyncConnection,
    in_transaction: bool,
) -> None:
    if in_transaction:
        connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
        await run(connection.begin())
    cursor = connection.cursor()
    sdk = ydb.aio if isinstance(cursor, dbapi.AsyncCursor) else ydb
    tx_type = sdk.QueryTxContext
    with patch.object(
        tx_type, "execute", autospec=True, side_effect=tx_type.execute
    ) as execute:
        await run(cursor.execute("SELECT 1", pool_id="analytics"))
        await run(cursor.executemany("SELECT 2", [{}]))
        await run(cursor.executemany("SELECT 3", [{}], pool_id=None))
        await run(cursor.execute("SELECT 4"))
        await run(cursor.execute("SELECT 5", pool_id=None))
    first, *following = execute.call_args_list
    assert first.kwargs["pool_id"] == "analytics"
    assert len(following) == 4
    assert all("pool_id" not in call.kwargs for call in following)


async def test_executemany_with_legacy_execute_override(
    connection: dbapi.Connection | dbapi.AsyncConnection,
) -> None:
    calls = []

    class LegacyCursor(dbapi.Cursor):
        def execute(self, query: str, parameters: Any = None) -> None:
            calls.append((query, parameters))
            super().execute(query, parameters)

    class LegacyAsyncCursor(dbapi.AsyncCursor):
        async def execute(self, query: str, parameters: Any = None) -> None:
            calls.append((query, parameters))
            await super().execute(query, parameters)

    connection._cursor_cls = (
        LegacyAsyncCursor
        if isinstance(connection, dbapi.AsyncConnection)
        else LegacyCursor
    )
    connection.pyformat = True
    cursor = connection.cursor()
    query = "SELECT %s"
    await run(cursor.executemany(query, [(1,), (2,)]))
    await run(cursor.executemany(query, [(3,), (4,)], pool_id=None))
    assert calls == [(query, (i,)) for i in range(1, 5)]


async def test_pool_id_is_keyword_only(
    connection: dbapi.Connection | dbapi.AsyncConnection,
) -> None:
    cursor = connection.cursor()
    with pytest.raises(TypeError):
        await run(cursor.execute("SELECT 1", None, "reports"))
    with pytest.raises(TypeError):
        await run(cursor.executemany("SELECT 1", [], "reports"))
    connection._session_pool.acquire.assert_not_called()


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_batch_result(connection_kwargs: dict, use_async: bool) -> None:
    if use_async:
        conn = await dbapi.async_connect(**connection_kwargs, pyformat=True)
    else:
        conn = dbapi.connect(**connection_kwargs, pyformat=True)
    try:
        cursor = conn.cursor()
        query = "SELECT %s AS value"
        await run(cursor.executemany(query, [(1,), (2,)], pool_id="default"))
        await run(cursor.executemany(query, [], pool_id="default"))
        with pytest.raises(dbapi.ProgrammingError, match="pool_id"):
            await run(cursor.execute("SELECT 1", pool_id="p\udc80"))
        assert cursor.rowcount == 1
        assert cursor.description[0][:2] == ("value", "Int64")
        assert cursor.fetchall() == [(2,)]
        await run(cursor.execute("SELECT 3"))
        assert cursor.fetchall() == [(3,)]
    finally:
        await run(conn.close())


async def test_aborted_transaction_is_not_retried(
    connection: dbapi.Connection | dbapi.AsyncConnection,
) -> None:
    connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
    await run(connection.begin())
    cursor = connection.cursor()
    driver = connection._driver
    error = ydb.Aborted("transaction aborted")
    driver.side_effect = [error, driver.return_value]

    with pytest.raises(dbapi.OperationalError) as exc:
        await run(cursor.execute("SELECT 1", pool_id="reports"))
    assert exc.value.original_error is error
    driver.assert_called_once()

    await run(cursor.execute("SELECT 2"))
    failed, following = driver.call_args_list
    assert failed.args[0].pool_id == "reports"
    assert following.args[0].pool_id == ""
    assert following.args[0].tx_control.commit_tx
