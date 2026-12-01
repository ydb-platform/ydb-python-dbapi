from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from collections.abc import Generator
from inspect import iscoroutine
from typing import Any
from unittest import mock

import pytest
import ydb
import ydb_dbapi
from sqlalchemy.util import await_only
from sqlalchemy.util import greenlet_spawn
from typing_extensions import Self
from ydb_dbapi import AsyncConnection
from ydb_dbapi import AsyncCursor
from ydb_dbapi import AsyncStreamCursor
from ydb_dbapi import Connection
from ydb_dbapi import Cursor
from ydb_dbapi import StreamCursor
from ydb_dbapi.utils import CursorStatus


def maybe_await(obj: callable) -> any:
    if not iscoroutine(obj):
        return obj
    return await_only(obj)


RESULT_SET_LENGTH = 4
RESULT_SET_COUNT = 3


class FakeSyncConnection:
    _tx_context = None

    def _raise_if_closed(self) -> None: ...

    def _invalidate_session(self) -> None: ...


class FakeAsyncConnection:
    _tx_context = None

    def _raise_if_closed(self) -> None: ...

    async def _invalidate_session(self) -> None: ...


class BaseCursorTestSuit:
    def _test_cursor_fetch_one(self, cursor: Cursor | AsyncCursor) -> None:
        yql_text = """
        SELECT id, val FROM table
        """
        maybe_await(cursor.execute(query=yql_text))

        for i in range(4):
            res = cursor.fetchone()
            assert res is not None
            assert res[0] == i

        assert cursor.fetchone() is None

    def _test_cursor_fetch_many(self, cursor: Cursor | AsyncCursor) -> None:
        yql_text = """
        SELECT id, val FROM table
        """
        maybe_await(cursor.execute(query=yql_text))

        res = cursor.fetchmany()
        assert res is not None
        assert len(res) == 1
        assert res[0][0] == 0

        res = cursor.fetchmany(size=2)
        assert res is not None
        assert len(res) == 2
        assert res[0][0] == 1
        assert res[1][0] == 2

        res = cursor.fetchmany(size=2)
        assert res is not None
        assert len(res) == 1
        assert res[0][0] == 3

        assert cursor.fetchmany(size=2) == []

    def _test_cursor_fetch_all(self, cursor: Cursor | AsyncCursor) -> None:
        yql_text = """
        SELECT id, val FROM table
        """
        maybe_await(cursor.execute(query=yql_text))

        assert cursor.rowcount == 4

        res = cursor.fetchall()
        assert res is not None
        assert len(res) == 4
        for i in range(4):
            assert res[i][0] == i

        assert cursor.fetchall() == []

    def _test_cursor_fetch_one_multiple_result_sets(
        self, cursor: Cursor | AsyncCursor
    ) -> None:
        yql_text = """
        SELECT id, val FROM table;
        SELECT id, val FROM table1;
        SELECT id, val FROM table2;
        """
        maybe_await(cursor.execute(query=yql_text))

        assert cursor.rowcount == 12

        for i in range(RESULT_SET_LENGTH * RESULT_SET_COUNT):
            res = cursor.fetchone()
            assert res is not None
            assert res[0] == i % RESULT_SET_LENGTH

        assert cursor.fetchone() is None
        assert not maybe_await(cursor.nextset())

    def _test_cursor_fetch_many_multiple_result_sets(
        self, cursor: Cursor | AsyncCursor
    ) -> None:
        yql_text = """
        SELECT id, val FROM table;
        SELECT id, val FROM table1;
        SELECT id, val FROM table2;
        """
        maybe_await(cursor.execute(query=yql_text))

        assert cursor.rowcount == 12

        halfsize = (RESULT_SET_LENGTH * RESULT_SET_COUNT) // 2
        for _ in range(2):
            res = cursor.fetchmany(size=halfsize)
            assert res is not None
            assert len(res) == halfsize

        assert cursor.fetchmany(2) == []
        assert not maybe_await(cursor.nextset())

    def _test_cursor_fetch_all_multiple_result_sets(
        self, cursor: Cursor | AsyncCursor
    ) -> None:
        yql_text = """
        SELECT id, val FROM table;
        SELECT id, val FROM table1;
        SELECT id, val FROM table2;
        """
        maybe_await(cursor.execute(query=yql_text))

        assert cursor.rowcount == 12

        res = cursor.fetchall()

        assert len(res) == RESULT_SET_COUNT * RESULT_SET_LENGTH

        assert cursor.fetchall() == []
        assert not maybe_await(cursor.nextset())

    def _test_execute_replaces_unread_result(
        self, cursor: Cursor | AsyncCursor
    ) -> None:
        maybe_await(cursor.execute("SELECT id FROM table ORDER BY id"))
        assert cursor.rowcount == RESULT_SET_LENGTH

        maybe_await(cursor.execute("SELECT 99 AS id"))

        assert cursor.rowcount == 1
        assert cursor.fetchall() == [(99,)]

    def _test_execute_resets_consumed_result_count(
        self, cursor: Cursor | AsyncCursor
    ) -> None:
        maybe_await(cursor.execute("SELECT id FROM table ORDER BY id"))
        assert len(cursor.fetchall()) == RESULT_SET_LENGTH

        maybe_await(cursor.execute("SELECT 99 AS id"))

        assert cursor.rowcount == 1
        assert cursor.fetchall() == [(99,)]

    def _test_execute_resets_description_for_statement_without_result(
        self, cursor: Cursor | AsyncCursor
    ) -> None:
        maybe_await(cursor.execute("SELECT id FROM table"))
        assert cursor.description is not None

        maybe_await(
            cursor.execute("UPSERT INTO table (id, val) VALUES (100, 100)")
        )

        assert cursor.description is None
        assert cursor.rowcount == -1

    def _test_cursor_state_after_error(
        self, cursor: Cursor | AsyncCursor
    ) -> None:
        query = "INSERT INTO table (id, val) VALUES (0,0)"
        with pytest.raises(ydb_dbapi.Error):
            maybe_await(cursor.execute(query=query))

        assert cursor._state == CursorStatus.finished


class TestCursor(BaseCursorTestSuit):
    @pytest.fixture
    def sync_cursor(
        self, session_pool_sync: ydb.QuerySessionPool
    ) -> Generator[Cursor]:
        cursor = Cursor(
            FakeSyncConnection(),
            session_pool_sync,
            ydb.QuerySerializableReadWrite(),
            request_settings=ydb.BaseRequestSettings(),
            retry_settings=ydb.RetrySettings(),
        )
        yield cursor
        cursor.close()

    def test_cursor_fetch_one(self, sync_cursor: Cursor) -> None:
        self._test_cursor_fetch_one(sync_cursor)

    def test_cursor_fetch_many(self, sync_cursor: Cursor) -> None:
        self._test_cursor_fetch_many(sync_cursor)

    def test_cursor_fetch_all(self, sync_cursor: Cursor) -> None:
        self._test_cursor_fetch_all(sync_cursor)

    def test_cursor_fetch_one_multiple_result_sets(
        self, sync_cursor: Cursor
    ) -> None:
        self._test_cursor_fetch_one_multiple_result_sets(sync_cursor)

    def test_cursor_fetch_many_multiple_result_sets(
        self, sync_cursor: Cursor
    ) -> None:
        self._test_cursor_fetch_many_multiple_result_sets(sync_cursor)

    def test_cursor_fetch_all_multiple_result_sets(
        self, sync_cursor: Cursor
    ) -> None:
        self._test_cursor_fetch_all_multiple_result_sets(sync_cursor)

    def test_execute_replaces_unread_result(self, sync_cursor: Cursor) -> None:
        self._test_execute_replaces_unread_result(sync_cursor)

    def test_execute_resets_consumed_result_count(
        self, sync_cursor: Cursor
    ) -> None:
        self._test_execute_resets_consumed_result_count(sync_cursor)

    def test_execute_resets_description_for_statement_without_result(
        self, sync_cursor: Cursor
    ) -> None:
        self._test_execute_resets_description_for_statement_without_result(
            sync_cursor
        )

    def test_cursor_state_after_error(self, sync_cursor: Cursor) -> None:
        self._test_cursor_state_after_error(sync_cursor)


class TestAsyncCursor(BaseCursorTestSuit):
    @pytest.fixture
    async def async_cursor(
        self, session_pool: ydb.aio.QuerySessionPool
    ) -> AsyncGenerator[Cursor]:
        cursor = AsyncCursor(
            FakeAsyncConnection(),
            session_pool,
            ydb.QuerySerializableReadWrite(),
            request_settings=ydb.BaseRequestSettings(),
            retry_settings=ydb.RetrySettings(),
        )
        yield cursor
        cursor.close()

    @pytest.mark.asyncio
    async def test_cursor_fetch_one(self, async_cursor: AsyncCursor) -> None:
        await greenlet_spawn(self._test_cursor_fetch_one, async_cursor)

    @pytest.mark.asyncio
    async def test_cursor_fetch_many(self, async_cursor: AsyncCursor) -> None:
        await greenlet_spawn(self._test_cursor_fetch_many, async_cursor)

    @pytest.mark.asyncio
    async def test_cursor_fetch_all(self, async_cursor: AsyncCursor) -> None:
        await greenlet_spawn(self._test_cursor_fetch_all, async_cursor)

    @pytest.mark.asyncio
    async def test_cursor_fetch_one_multiple_result_sets(
        self, async_cursor: AsyncCursor
    ) -> None:
        await greenlet_spawn(
            self._test_cursor_fetch_one_multiple_result_sets, async_cursor
        )

    @pytest.mark.asyncio
    async def test_cursor_fetch_many_multiple_result_sets(
        self, async_cursor: AsyncCursor
    ) -> None:
        await greenlet_spawn(
            self._test_cursor_fetch_many_multiple_result_sets, async_cursor
        )

    @pytest.mark.asyncio
    async def test_cursor_fetch_all_multiple_result_sets(
        self, async_cursor: AsyncCursor
    ) -> None:
        await greenlet_spawn(
            self._test_cursor_fetch_all_multiple_result_sets, async_cursor
        )

    @pytest.mark.asyncio
    async def test_execute_replaces_unread_result(
        self, async_cursor: AsyncCursor
    ) -> None:
        await greenlet_spawn(
            self._test_execute_replaces_unread_result, async_cursor
        )

    @pytest.mark.asyncio
    async def test_execute_resets_consumed_result_count(
        self, async_cursor: AsyncCursor
    ) -> None:
        await greenlet_spawn(
            self._test_execute_resets_consumed_result_count, async_cursor
        )

    @pytest.mark.asyncio
    async def test_execute_resets_description_for_statement_without_result(
        self, async_cursor: AsyncCursor
    ) -> None:
        await greenlet_spawn(
            self._test_execute_resets_description_for_statement_without_result,
            async_cursor,
        )

    @pytest.mark.asyncio
    async def test_cursor_state_after_error(
        self, async_cursor: AsyncCursor
    ) -> None:
        await greenlet_spawn(self._test_cursor_state_after_error, async_cursor)


# Mock-based stream cursor tests


RESULT_SET_LENGTH = 4
RESULT_SET_COUNT = 3


def make_result_sets(count: int = 1) -> list[mock.MagicMock]:
    result_sets = []
    for _ in range(count):
        rs = mock.MagicMock()
        rs.rows = [(row_id, row_id) for row_id in range(RESULT_SET_LENGTH)]
        rs.columns = []
        result_sets.append(rs)
    return result_sets


class _SyncStream:
    def __init__(self, result_sets: list) -> None:
        self._result_sets = iter(result_sets)
        self.cancelled = False

    def __iter__(self) -> _SyncStream:
        return self

    def __next__(self) -> Any:
        return next(self._result_sets)

    def cancel(self) -> None:
        self.cancelled = True

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        for _ in self:
            pass


class _AsyncStream:
    def __init__(self, result_sets: list) -> None:
        self._result_sets = iter(result_sets)
        self.cancelled = False

    def __aiter__(self) -> _AsyncStream:
        return self

    async def __anext__(self) -> Any:
        try:
            return next(self._result_sets)
        except StopIteration as exc:
            raise StopAsyncIteration from exc

    def cancel(self) -> None:
        self.cancelled = True

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        async for _ in self:
            pass


class _FailingSyncStream(_SyncStream):
    def __next__(self) -> Any:
        raise ydb.issues.GenericError("boom")


class _FailingAsyncStream(_AsyncStream):
    async def __anext__(self) -> Any:
        raise ydb.issues.GenericError("boom")


class _BadSessionSyncStream(_SyncStream):
    def __init__(self) -> None:
        super().__init__([])

    def __next__(self) -> Any:
        raise ydb.issues.BadSession("session is gone")


class _BadSessionAsyncStream(_AsyncStream):
    def __init__(self) -> None:
        super().__init__([])

    async def __anext__(self) -> Any:
        raise ydb.issues.BadSession("session is gone")


def _make_sync_cursor(result_sets: list) -> StreamCursor:
    session = mock.MagicMock()
    session.deleted = False
    stream = _SyncStream(result_sets)
    session.transaction.return_value.execute.return_value = stream

    def _delete() -> None:
        session.deleted = True

    session.delete.side_effect = _delete

    pool = mock.MagicMock()
    pool.acquire.return_value = session
    released: list = []
    pool.release.side_effect = lambda s: released.append(s)
    pool.released_sessions = released
    pool.session = session

    connection = mock.MagicMock()
    connection._tx_context = None
    connection._set_current_cursor = mock.MagicMock()
    connection._clear_current_cursor = mock.MagicMock()
    connection._invalidate_session = mock.MagicMock()

    cursor = StreamCursor(
        connection,
        pool,
        ydb.QuerySerializableReadWrite(),
        request_settings=ydb.BaseRequestSettings(),
        retry_settings=ydb.RetrySettings(),
    )
    cursor._test_pool = pool
    cursor._test_session = session
    return cursor


def _make_async_cursor(result_sets: list) -> AsyncStreamCursor:
    session = mock.AsyncMock()
    session.deleted = False
    stream = _AsyncStream(result_sets)
    tx = mock.MagicMock()
    tx.execute = mock.AsyncMock(return_value=stream)
    session.transaction = mock.MagicMock(return_value=tx)

    async def _delete() -> None:
        session.deleted = True

    session.delete.side_effect = _delete

    pool = mock.MagicMock()
    pool.acquire = mock.AsyncMock(return_value=session)
    released: list = []

    async def _release(s: Any) -> None:
        released.append(s)

    pool.release = mock.AsyncMock(side_effect=_release)
    pool.released_sessions = released
    pool.session = session

    connection = mock.MagicMock()
    connection._tx_context = None
    connection._set_current_cursor = mock.MagicMock()
    connection._clear_current_cursor = mock.MagicMock()
    connection._invalidate_session = mock.AsyncMock()

    cursor = AsyncStreamCursor(
        connection,
        pool,
        ydb.QuerySerializableReadWrite(),
        request_settings=ydb.BaseRequestSettings(),
        retry_settings=ydb.RetrySettings(),
    )
    cursor._test_pool = pool
    cursor._test_session = session
    return cursor


class TestStreamCursor:
    def test_release_error_at_eof_finishes_cursor(self) -> None:
        cursor = _make_sync_cursor(make_result_sets())
        cursor.execute("SELECT 1")
        cursor._session_pool.release.side_effect = RuntimeError("release")
        with pytest.raises(ydb_dbapi.DatabaseError):
            cursor.fetchall()

        cursor._connection._unregister_stream_cursor.assert_called_with(cursor)
        assert cursor._state == CursorStatus.finished
        cursor._session_pool.release.side_effect = None
        tx = cursor._session_pool.session.transaction.return_value
        tx.execute.return_value = _SyncStream(make_result_sets())
        cursor.execute("SELECT 1")
        assert cursor.fetchall() == [(i, i) for i in range(RESULT_SET_LENGTH)]

    def _make_cursor(self, result_sets: list) -> StreamCursor:
        return _make_sync_cursor(result_sets)

    def test_stream_cursor_fetch_one(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        try:
            cursor.execute("SELECT id, val FROM table")

            assert cursor.rowcount == -1

            for i in range(RESULT_SET_LENGTH):
                row = cursor.fetchone()
                assert row is not None
                assert row[0] == i

            assert cursor.fetchone() is None
            assert cursor.rowcount == RESULT_SET_LENGTH
        finally:
            cursor.close()

    def test_stream_cursor_fetch_many(self) -> None:
        cursor = self._make_cursor(make_result_sets(RESULT_SET_COUNT))
        try:
            cursor.execute(
                """
                SELECT id, val FROM table;
                SELECT id, val FROM table1;
                SELECT id, val FROM table2;
                """
            )

            assert cursor.rowcount == -1

            rows = cursor.fetchmany(size=5)
            assert len(rows) == 5
            assert cursor.rowcount == -1

            rows = cursor.fetchmany(size=7)
            assert len(rows) == 7
            assert cursor.fetchmany(size=1) == []
            assert cursor.rowcount == RESULT_SET_LENGTH * RESULT_SET_COUNT
        finally:
            cursor.close()

    def test_stream_cursor_fetch_all(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        try:
            cursor.execute("SELECT id, val FROM table")

            rows = cursor.fetchall()
            assert len(rows) == RESULT_SET_LENGTH
            assert cursor.rowcount == RESULT_SET_LENGTH
            assert cursor.fetchall() == []
        finally:
            cursor.close()

    def test_stream_cursor_releases_session_after_drain(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        pool = cursor._session_pool
        try:
            cursor.execute("SELECT id, val FROM table")
            cursor.fetchall()

            assert pool.released_sessions == [pool.session]
            assert pool.session.deleted is False
        finally:
            cursor.close()

    def test_stream_cursor_discards_session_on_close(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        pool = cursor._session_pool
        cursor.execute("SELECT id, val FROM table")
        cursor.close()

        assert pool.session.deleted is True
        assert pool.released_sessions == [pool.session]

    def test_stream_cursor_cancels_stream_on_close(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        cursor.execute("SELECT id, val FROM table")
        stream = cursor._stream
        cursor.close()

        assert stream is not None
        assert stream.cancelled is True

    def test_stream_cursor_invalidate_owner_session_on_error(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        pool = cursor._session_pool
        failing_session = mock.MagicMock()
        failing_session.deleted = False
        failing_stream = _FailingSyncStream(make_result_sets())
        failing_session.transaction.return_value.execute.return_value = (
            failing_stream
        )

        def _delete() -> None:
            failing_session.deleted = True

        failing_session.delete.side_effect = _delete
        pool.session = failing_session
        pool.acquire.return_value = failing_session

        with pytest.raises(ydb_dbapi.Error):
            cursor.execute("SELECT id, val FROM table")

        assert pool.session.deleted is True
        assert pool.released_sessions == [pool.session]
        assert cursor._state == CursorStatus.finished

    def test_stream_cursor_invalid_parameters_keeps_cursor_usable(
        self,
    ) -> None:
        cursor = self._make_cursor(make_result_sets())
        try:
            with pytest.raises(ydb_dbapi.ProgrammingError):
                cursor.execute("SELECT id FROM table", [1, 2])

            assert cursor._state != CursorStatus.running

            cursor.execute("SELECT id, val FROM table")
            assert cursor.fetchone() == (0, 0)
        finally:
            cursor.close()

    def test_stream_cursor_retries_first_response(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        pool = cursor._session_pool
        failing_session = mock.MagicMock()
        failing_session.transaction.return_value.execute.return_value = (
            _BadSessionSyncStream()
        )
        pool.acquire.side_effect = [failing_session, pool.session]

        try:
            cursor.execute("SELECT id, val FROM table")

            assert pool.released_sessions == [failing_session]
            assert cursor.fetchall() == [
                (row_id, row_id) for row_id in range(RESULT_SET_LENGTH)
            ]
            assert pool.released_sessions == [failing_session, pool.session]
            assert cursor._state == CursorStatus.finished
        finally:
            cursor.close()


class TestAsyncStreamCursor:
    @pytest.mark.asyncio
    async def test_cancel_while_discarding_failed_retry(self) -> None:
        cursor = _make_async_cursor(make_result_sets())
        pool = cursor._session_pool
        deleting = asyncio.Event()
        finish_delete = asyncio.Event()

        async def delete() -> None:
            deleting.set()
            await finish_delete.wait()

        pool.session.delete.side_effect = delete
        pool.session.transaction.return_value.execute.side_effect = [
            _BadSessionAsyncStream(),
            _AsyncStream(make_result_sets()),
        ]
        task = asyncio.create_task(cursor.execute("SELECT 1"))
        try:
            await asyncio.wait_for(deleting.wait(), timeout=2)
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
        finally:
            finish_delete.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        pool.acquire.assert_awaited_once()
        assert pool.released_sessions == [pool.session]
        assert cursor._state == CursorStatus.finished

    @pytest.mark.asyncio
    async def test_first_read_failure_survives_release_failure(self) -> None:
        cursor = _make_async_cursor(make_result_sets())
        pool = cursor._session_pool
        pool.session.transaction.return_value.execute.return_value = (
            _FailingAsyncStream([])
        )
        pool.release.side_effect = RuntimeError("release failed")
        with pytest.raises(ydb_dbapi.DataError, match="boom"):
            await cursor.execute("SELECT 1")
        pool.release.assert_awaited_once()

    def _make_cursor(self, result_sets: list) -> AsyncStreamCursor:
        return _make_async_cursor(result_sets)

    @pytest.mark.asyncio
    async def test_stream_cursor_fetch_one(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        try:
            await cursor.execute("SELECT id, val FROM table")

            assert cursor.rowcount == -1

            for i in range(RESULT_SET_LENGTH):
                row = await cursor.fetchone()
                assert row is not None
                assert row[0] == i

            assert await cursor.fetchone() is None
            assert cursor.rowcount == RESULT_SET_LENGTH
        finally:
            await cursor.close()

    @pytest.mark.asyncio
    async def test_stream_cursor_fetch_many(self) -> None:
        cursor = self._make_cursor(make_result_sets(RESULT_SET_COUNT))
        try:
            await cursor.execute(
                """
                SELECT id, val FROM table;
                SELECT id, val FROM table1;
                SELECT id, val FROM table2;
                """
            )

            assert cursor.rowcount == -1

            rows = await cursor.fetchmany(size=5)
            assert len(rows) == 5
            assert cursor.rowcount == -1

            rows = await cursor.fetchmany(size=7)
            assert len(rows) == 7
            assert await cursor.fetchmany(size=1) == []
            assert cursor.rowcount == RESULT_SET_LENGTH * RESULT_SET_COUNT
        finally:
            await cursor.close()

    @pytest.mark.asyncio
    async def test_stream_cursor_fetch_all(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        try:
            await cursor.execute("SELECT id, val FROM table")

            rows = await cursor.fetchall()
            assert len(rows) == RESULT_SET_LENGTH
            assert cursor.rowcount == RESULT_SET_LENGTH
            assert await cursor.fetchall() == []
        finally:
            await cursor.close()

    @pytest.mark.asyncio
    async def test_stream_cursor_discards_session_on_close(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        pool = cursor._session_pool
        await cursor.execute("SELECT id, val FROM table")
        await cursor.close()

        assert pool.session.deleted is True
        assert pool.released_sessions == [pool.session]

    @pytest.mark.asyncio
    async def test_stream_cursor_invalidate_owner_session_on_error(
        self,
    ) -> None:
        cursor = self._make_cursor(make_result_sets())
        pool = cursor._session_pool
        failing_session = mock.AsyncMock()
        failing_session.deleted = False
        failing_stream = _FailingAsyncStream(make_result_sets())
        tx = mock.MagicMock()
        tx.execute = mock.AsyncMock(return_value=failing_stream)
        failing_session.transaction = mock.MagicMock(return_value=tx)

        async def _delete() -> None:
            failing_session.deleted = True

        failing_session.delete.side_effect = _delete
        pool.session = failing_session
        pool.acquire = mock.AsyncMock(return_value=failing_session)

        with pytest.raises(ydb_dbapi.Error):
            await cursor.execute("SELECT id, val FROM table")

        assert pool.session.deleted is True
        assert pool.released_sessions == [pool.session]
        assert cursor._state == CursorStatus.finished

    @pytest.mark.asyncio
    async def test_stream_cursor_invalid_parameters_keeps_cursor_usable(
        self,
    ) -> None:
        cursor = self._make_cursor(make_result_sets())
        try:
            with pytest.raises(ydb_dbapi.ProgrammingError):
                await cursor.execute("SELECT id FROM table", [1, 2])

            assert cursor._state != CursorStatus.running

            await cursor.execute("SELECT id, val FROM table")
            assert await cursor.fetchone() == (0, 0)
        finally:
            await cursor.close()

    @pytest.mark.asyncio
    async def test_stream_cursor_retries_first_response(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        pool = cursor._session_pool
        failing_session = mock.AsyncMock()
        tx = mock.MagicMock()
        tx.execute = mock.AsyncMock(return_value=_BadSessionAsyncStream())
        failing_session.transaction = mock.MagicMock(return_value=tx)
        pool.acquire = mock.AsyncMock(
            side_effect=[failing_session, pool.session]
        )

        try:
            await cursor.execute("SELECT id, val FROM table")

            assert pool.released_sessions == [failing_session]
            assert await cursor.fetchall() == [
                (row_id, row_id) for row_id in range(RESULT_SET_LENGTH)
            ]
            assert pool.released_sessions == [failing_session, pool.session]
            assert cursor._state == CursorStatus.finished
        finally:
            await cursor.close()

    @pytest.mark.asyncio
    async def test_stream_cursor_releases_session_on_cancel(self) -> None:
        cursor = self._make_cursor(make_result_sets())
        pool = cursor._session_pool
        session = pool.session
        session.transaction.return_value.execute = mock.AsyncMock(
            side_effect=asyncio.CancelledError()
        )

        with pytest.raises(asyncio.CancelledError):
            await cursor.execute("SELECT id, val FROM table")

        assert pool.released_sessions == [session]
        assert cursor._state == CursorStatus.finished

    @pytest.mark.asyncio
    async def test_stream_cursor_releases_session_on_cancelled_first_response(
        self,
    ) -> None:
        cursor = self._make_cursor(make_result_sets())
        pool = cursor._session_pool
        session = pool.session
        stream = session.transaction.return_value.execute.return_value

        async def _cancelled_next() -> Any:
            raise asyncio.CancelledError

        stream.__anext__ = _cancelled_next

        with pytest.raises(asyncio.CancelledError):
            await cursor.execute("SELECT id, val FROM table")

        assert session.deleted is True
        assert pool.released_sessions == [session]
        assert cursor._state == CursorStatus.finished

    @pytest.mark.asyncio
    async def test_stream_cursor_releases_session_when_close_cancelled(
        self,
    ) -> None:
        cursor = self._make_cursor(make_result_sets())
        pool = cursor._session_pool
        session = pool.session

        async def _cancelled_delete() -> None:
            raise asyncio.CancelledError

        session.delete.side_effect = _cancelled_delete
        await cursor.execute("SELECT id, val FROM table")

        await cursor.close()

        assert pool.released_sessions == [session]
        assert cursor._state == CursorStatus.closed


class TestCloseStreams:
    @pytest.mark.asyncio
    async def test_release_failure_is_reported_after_closing_streams(
        self,
    ) -> None:
        connection = object.__new__(AsyncConnection)
        connection._tx_context = None
        connection._current_cursor = None
        connection._active_stream_cursors = set()
        first = _make_async_cursor(make_result_sets())
        second = _make_async_cursor(make_result_sets())
        for cursor in (first, second):
            cursor._connection = connection
            await cursor.execute("SELECT 1")
        failure = RuntimeError("release failed")
        first._session_pool.release.side_effect = failure

        with pytest.raises(ydb_dbapi.DatabaseError) as caught:
            await connection.close_streams()

        assert caught.value.__cause__ is failure
        assert first.is_closed
        assert second.is_closed
        assert not connection._active_stream_cursors
        second._session_pool.release.assert_awaited_once()

    def test_close_streams_closes_all_and_raises_first(self) -> None:
        first = mock.MagicMock()
        first.close.side_effect = ydb_dbapi.ProgrammingError("boom")
        second = mock.MagicMock()
        connection = object.__new__(Connection)
        connection._active_stream_cursors = {first, second}
        connection._current_cursor = None

        with pytest.raises(ydb_dbapi.ProgrammingError):
            connection.close_streams()

        first.close.assert_called_once()
        second.close.assert_called_once()
        assert connection._active_stream_cursors == set()
        assert connection._current_cursor is None

    @pytest.mark.asyncio
    async def test_async_close_streams_closes_all_and_raises_first(
        self,
    ) -> None:
        first = mock.AsyncMock()
        first.close.side_effect = ydb_dbapi.ProgrammingError("boom")
        second = mock.AsyncMock()
        connection = object.__new__(AsyncConnection)
        connection._active_stream_cursors = {first, second}
        connection._current_cursor = None

        with pytest.raises(ydb_dbapi.ProgrammingError):
            await connection.close_streams()

        first.close.assert_awaited_once()
        second.close.assert_awaited_once()
        assert connection._active_stream_cursors == set()
        assert connection._current_cursor is None


class TestExecuteSchemePyformat:
    @staticmethod
    def _make_sync_cursor(pyformat: bool = True) -> Cursor:
        return Cursor(
            connection=mock.MagicMock(),
            session_pool=mock.MagicMock(),
            tx_mode=ydb.QuerySerializableReadWrite(),
            request_settings=ydb.BaseRequestSettings(),
            retry_settings=ydb.RetrySettings(),
            pyformat=pyformat,
        )

    @staticmethod
    def _make_async_cursor(pyformat: bool = True) -> AsyncCursor:
        return AsyncCursor(
            connection=mock.MagicMock(),
            session_pool=mock.MagicMock(),
            tx_mode=ydb.QuerySerializableReadWrite(),
            request_settings=ydb.BaseRequestSettings(),
            retry_settings=ydb.RetrySettings(),
            pyformat=pyformat,
        )

    @pytest.mark.parametrize(
        ("query", "parameters", "expected_query", "expected_keys"),
        [
            ("SELECT %(value)s", {"value": 1}, "SELECT $value", {"$value"}),
            ("SELECT %s", [1], "SELECT $p1", {"$p1"}),
        ],
    )
    def test_sync_cursor_converts_parameters(
        self,
        query: str,
        parameters: Any,
        expected_query: str,
        expected_keys: set,
    ) -> None:
        for cursor in (self._make_sync_cursor(), _make_sync_cursor([])):
            cursor._pyformat = True
            cursor._execute_generic_query = mock.MagicMock(return_value=[])

            cursor.execute_scheme(query, parameters)

            call = cursor._execute_generic_query.call_args
            assert call.kwargs["query"] == expected_query
            assert set(call.kwargs["parameters"]) == expected_keys

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("query", "parameters", "expected_query", "expected_keys"),
        [
            ("SELECT %(value)s", {"value": 1}, "SELECT $value", {"$value"}),
            ("SELECT %s", [1], "SELECT $p1", {"$p1"}),
        ],
    )
    async def test_async_cursor_converts_parameters(
        self,
        query: str,
        parameters: Any,
        expected_query: str,
        expected_keys: set,
    ) -> None:
        for cursor in (self._make_async_cursor(), _make_async_cursor([])):
            cursor._pyformat = True
            cursor._execute_generic_query = mock.AsyncMock(return_value=[])

            await cursor.execute_scheme(query, parameters)

            call = cursor._execute_generic_query.call_args
            assert call.kwargs["query"] == expected_query
            assert set(call.kwargs["parameters"]) == expected_keys


class TestExecutePyformat:
    def test_sync_buffered_cursor_converts_parameters(self) -> None:
        cursor = TestExecuteSchemePyformat._make_sync_cursor()
        cursor._connection._tx_context = None
        cursor._execute_session_query = mock.MagicMock(return_value=[])

        cursor.execute("SELECT %s", [1])

        call = cursor._execute_session_query.call_args
        assert call.kwargs["query"] == "SELECT $p1"
        assert set(call.kwargs["parameters"]) == {"$p1"}

    @pytest.mark.asyncio
    async def test_async_buffered_cursor_converts_parameters(self) -> None:
        cursor = TestExecuteSchemePyformat._make_async_cursor()
        cursor._connection._tx_context = None
        cursor._execute_session_query = mock.AsyncMock(return_value=[])

        await cursor.execute("SELECT %s", [1])

        call = cursor._execute_session_query.call_args
        assert call.kwargs["query"] == "SELECT $p1"
        assert set(call.kwargs["parameters"]) == {"$p1"}

    def test_sync_stream_cursor_converts_parameters(self) -> None:
        cursor = _make_sync_cursor(make_result_sets())
        cursor._pyformat = True
        try:
            cursor.execute("SELECT %s", [1])

            call = cursor._test_session.transaction.return_value.execute
            assert call.call_args.kwargs["query"] == "SELECT $p1"
            assert set(call.call_args.kwargs["parameters"]) == {"$p1"}
        finally:
            cursor.close()

    @pytest.mark.asyncio
    async def test_async_stream_cursor_converts_parameters(self) -> None:
        cursor = _make_async_cursor(make_result_sets())
        cursor._pyformat = True
        try:
            await cursor.execute("SELECT %s", [1])

            call = cursor._test_session.transaction.return_value.execute
            assert call.call_args.kwargs["query"] == "SELECT $p1"
            assert set(call.call_args.kwargs["parameters"]) == {"$p1"}
        finally:
            await cursor.close()
