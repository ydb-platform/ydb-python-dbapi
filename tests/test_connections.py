from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from collections.abc import Generator
from contextlib import suppress
from inspect import iscoroutine

import pytest
import pytest_asyncio
import ydb
import ydb_dbapi as dbapi
from sqlalchemy.util import await_only
from sqlalchemy.util import greenlet_spawn
from ydb.aio.query.base import AsyncResponseContextIterator


def maybe_await(obj: callable) -> any:
    if not iscoroutine(obj):
        return obj
    return await_only(obj)


class BaseDBApiTestSuit:
    def _check_connection_lifecycle(
        self, connection: dbapi.Connection | dbapi.AsyncConnection
    ) -> None:
        connect = (
            dbapi.async_connect
            if isinstance(connection, dbapi.AsyncConnection)
            else dbapi.connect
        )
        shared = maybe_await(
            connect(ydb_session_pool=connection._session_pool)
        )
        try:
            shared.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
            maybe_await(shared.begin())
            original_session = shared._session
            original_tx = shared._tx_context
            with pytest.raises(dbapi.ProgrammingError):
                maybe_await(shared.begin())
            assert shared._session is original_session
            assert shared._tx_context is original_tx
            maybe_await(shared.rollback())
            buffered = shared.cursor()
            stream = shared.cursor(stream_results=True)
            maybe_await(buffered.execute("SELECT 1"))
            maybe_await(shared.close())
            for operation in (
                shared.cursor,
                shared.begin,
                shared.commit,
                shared.rollback,
                shared.get_table_names,
                buffered.fetchone,
                lambda: buffered.execute("SELECT 2"),
                lambda: stream.execute("SELECT 2"),
            ):
                with pytest.raises(dbapi.InterfaceError, match="closed"):
                    maybe_await(operation())
            sibling = connection.cursor()
            maybe_await(sibling.execute("SELECT 42"))
            assert sibling.fetchone() == (42,)
            sibling.close()
        finally:
            maybe_await(shared.close())

    def _check_buffered_parameter_error(
        self, connection: dbapi.Connection | dbapi.AsyncConnection
    ) -> None:
        connection.pyformat = True
        cursor = connection.cursor()
        for execute in (cursor.execute, cursor.execute_scheme):
            with pytest.raises(dbapi.DataError, match="Int64"):
                maybe_await(execute("SELECT %s", [2**70]))
            maybe_await(execute("SELECT %s", [42]))
            assert cursor.fetchone() == (42,)
        cursor.close()

    def _test_isolation_level_read_only(
        self,
        connection: dbapi.Connection,
        isolation_level: str,
        read_only: bool,
    ) -> None:
        cursor = connection.cursor()
        with suppress(dbapi.DatabaseError):
            maybe_await(cursor.execute_scheme("DROP TABLE foo"))
        maybe_await(
            cursor.execute_scheme(
                "CREATE TABLE foo(id Int64 NOT NULL, PRIMARY KEY (id))"
            )
        )

        connection.set_isolation_level(isolation_level)
        cursor = connection.cursor()
        maybe_await(connection.begin())

        query = "UPSERT INTO foo(id) VALUES (1)"
        if read_only:
            with pytest.raises(dbapi.DatabaseError):
                maybe_await(cursor.execute(query))
        else:
            maybe_await(cursor.execute(query))

        maybe_await(connection.rollback())

        maybe_await(cursor.execute_scheme("DROP TABLE foo"))

    def _test_commit_rollback_after_begin(
        self,
        connection: dbapi.Connection,
        isolation_level: str,
    ) -> None:
        connection.set_isolation_level(isolation_level)

        for _ in range(10):
            maybe_await(connection.begin())
            maybe_await(connection.commit())

        for _ in range(10):
            maybe_await(connection.begin())
            maybe_await(connection.rollback())

    def _test_close_releases_session_after_rollback_error(
        self,
        connection: dbapi.Connection,
    ) -> None:
        connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
        maybe_await(connection.begin())

        acquired_session = connection._session
        assert acquired_session is not None

        released = []
        session_pool = connection._session_pool
        tx_context = connection._tx_context
        original_release = session_pool.release
        original_rollback = tx_context.rollback

        def release(session: ydb.QuerySession) -> any:
            released.append(session)
            return original_release(session)

        def failing_rollback(*args: any, **kwargs: any) -> None:
            raise ydb.issues.BadSession("session is invalidated")

        session_pool.release = release
        tx_context.rollback = failing_rollback

        try:
            with pytest.raises(dbapi.Error):
                maybe_await(connection.close())

            assert released == [acquired_session]
            assert connection._session is None
            assert connection._tx_context is None
        finally:
            session_pool.release = original_release
            tx_context.rollback = original_rollback

    def _create_tx_context_table(self, connection: dbapi.Connection) -> None:
        cur = connection.cursor()
        maybe_await(
            cur.execute_scheme(
                """
                DROP TABLE IF EXISTS test_tx_context;
                CREATE TABLE test_tx_context (
                id Int64 NOT NULL,
                val Int64,
                PRIMARY KEY(id)
                )
                """
            )
        )
        maybe_await(cur.close())

    def _count_tx_context_rows(self, connection: dbapi.Connection) -> int:
        cur = connection.cursor()
        maybe_await(cur.execute("SELECT COUNT(*) FROM test_tx_context"))
        row = cur.fetchone()
        maybe_await(cur.close())
        assert row is not None
        return row[0]

    def _test_cursor_created_before_begin_uses_transaction(
        self,
        connection: dbapi.Connection,
    ) -> None:
        self._create_tx_context_table(connection)
        connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)

        cur = connection.cursor()
        maybe_await(connection.begin())
        maybe_await(
            cur.execute("INSERT INTO test_tx_context(id, val) VALUES (1, 1)")
        )
        maybe_await(connection.rollback())

        assert self._count_tx_context_rows(connection) == 0

        maybe_await(cur.close())
        maybe_await(
            connection.cursor().execute_scheme("DROP TABLE test_tx_context")
        )

    def _test_cursor_is_reusable_after_commit(
        self,
        connection: dbapi.Connection,
    ) -> None:
        self._create_tx_context_table(connection)
        connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)

        maybe_await(connection.begin())
        cur = connection.cursor()
        maybe_await(
            cur.execute("INSERT INTO test_tx_context(id, val) VALUES (1, 1)")
        )
        maybe_await(connection.commit())

        # the finished transaction must not be reused by the same cursor
        maybe_await(
            cur.execute("INSERT INTO test_tx_context(id, val) VALUES (2, 2)")
        )

        assert self._count_tx_context_rows(connection) == 2

        maybe_await(cur.close())
        maybe_await(
            connection.cursor().execute_scheme("DROP TABLE test_tx_context")
        )

    def _test_stream_cursor_fetch(self, connection: dbapi.Connection) -> None:
        cur = connection.cursor()
        maybe_await(cur.execute_scheme("DROP TABLE IF EXISTS stream_table"))
        maybe_await(
            cur.execute_scheme(
                """
                CREATE TABLE stream_table (
                id Int64 NOT NULL,
                val Int64,
                PRIMARY KEY(id)
                )
                """
            )
        )
        maybe_await(
            cur.execute(
                "UPSERT INTO stream_table (id, val) "
                "VALUES (0,0),(1,1),(2,2),(3,3)"
            )
        )
        maybe_await(cur.close())

        stream = connection.cursor(stream_results=True)
        maybe_await(stream.execute("SELECT id FROM stream_table ORDER BY id"))

        assert stream.rowcount == -1
        assert maybe_await(stream.fetchmany(size=3)) == [(0,), (1,), (2,)]
        assert stream.rowcount == -1
        assert maybe_await(stream.fetchall()) == [(3,)]
        assert stream.rowcount == 4

        maybe_await(stream.close())
        maybe_await(
            connection.cursor().execute_scheme("DROP TABLE stream_table")
        )

    def _test_stream_cursor_interactive_transaction_guard(
        self, connection: dbapi.Connection
    ) -> None:
        cur = connection.cursor()
        maybe_await(
            cur.execute_scheme("DROP TABLE IF EXISTS stream_guard_table")
        )
        maybe_await(
            cur.execute_scheme(
                """
                CREATE TABLE stream_guard_table (
                id Int64 NOT NULL,
                val Int64,
                PRIMARY KEY(id)
                )
                """
            )
        )
        maybe_await(
            cur.execute(
                "UPSERT INTO stream_guard_table (id, val) "
                "VALUES (0,0),(1,1),(2,2),(3,3)"
            )
        )
        maybe_await(cur.close())

        connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
        maybe_await(connection.begin())

        stream = connection.cursor(stream_results=True)
        maybe_await(
            stream.execute("SELECT id FROM stream_guard_table ORDER BY id")
        )
        assert connection._current_cursor is stream

        other = connection.cursor()
        with pytest.raises(dbapi.ProgrammingError):
            maybe_await(other.execute("SELECT id FROM stream_guard_table"))

        with pytest.raises(dbapi.ProgrammingError):
            maybe_await(connection.commit())

        rows = []
        while True:
            row = maybe_await(stream.fetchone())
            if row is None:
                break
            rows.append(row)
        assert len(rows) == 4
        assert connection._current_cursor is None

        maybe_await(connection.rollback())

        maybe_await(other.close())
        maybe_await(stream.close())
        maybe_await(
            connection.cursor().execute_scheme("DROP TABLE stream_guard_table")
        )

    def _test_connection(self, connection: dbapi.Connection) -> None:
        maybe_await(connection.commit())
        maybe_await(connection.rollback())

        cur = connection.cursor()
        with suppress(dbapi.DatabaseError):
            maybe_await(cur.execute_scheme("DROP TABLE foo"))

        assert not maybe_await(connection.check_exists("/local/foo"))
        with pytest.raises(dbapi.ProgrammingError):
            maybe_await(connection.describe("/local/foo"))

        maybe_await(
            cur.execute_scheme(
                "CREATE TABLE foo(id Int64 NOT NULL, PRIMARY KEY (id))"
            )
        )

        assert maybe_await(connection.check_exists("/local/foo"))

        col = (maybe_await(connection.describe("/local/foo"))).columns[0]
        assert col.name == "id"
        assert col.type == ydb.PrimitiveType.Int64

        maybe_await(cur.execute_scheme("DROP TABLE foo"))
        maybe_await(cur.close())

    def _test_cursor_raw_query(self, connection: dbapi.Connection) -> None:
        cur = connection.cursor()
        assert cur

        with suppress(dbapi.DatabaseError):
            maybe_await(cur.execute_scheme("DROP TABLE test"))

        maybe_await(
            cur.execute_scheme(
                "CREATE TABLE test("
                "id Int64 NOT NULL, text Utf8, PRIMARY KEY (id))"
            )
        )

        maybe_await(
            cur.execute(
                """
            DECLARE $data AS List<Struct<id:Int64, text: Utf8>>;

            INSERT INTO test SELECT id, text FROM AS_TABLE($data);
            """,
                {
                    "$data": ydb.TypedValue(
                        [
                            {"id": 17, "text": "seventeen"},
                            {"id": 21, "text": "twenty one"},
                        ],
                        ydb.ListType(
                            ydb.StructType()
                            .add_member("id", ydb.PrimitiveType.Int64)
                            .add_member("text", ydb.PrimitiveType.Utf8)
                        ),
                    )
                },
            )
        )

        maybe_await(cur.execute_scheme("DROP TABLE test"))

        maybe_await(cur.close())

    def _test_cursor_pyformat_query(
        self,
        connection: dbapi.Connection,
    ) -> None:
        cur = connection.cursor()

        with suppress(dbapi.DatabaseError):
            maybe_await(cur.execute_scheme("DROP TABLE test_pyformat"))

        maybe_await(
            cur.execute_scheme(
                """
                CREATE TABLE test_pyformat(
                    id Int64 NOT NULL,
                    text Utf8,
                    PRIMARY KEY (id)
                )
                """
            )
        )

        maybe_await(
            cur.execute(
                "UPSERT INTO test_pyformat(id, text) VALUES (%s, %s)",
                [17, "seventeen"],
            )
        )
        maybe_await(
            cur.execute(
                "SELECT text FROM test_pyformat WHERE id = %(id)s",
                {"id": 17},
            )
        )

        row = cur.fetchone()
        assert row is not None
        assert row[0] == "seventeen"

        maybe_await(cur.execute_scheme("DROP TABLE test_pyformat"))
        maybe_await(cur.close())

    def _test_errors(
        self,
        connection: dbapi.Connection,
        connect_method: callable = dbapi.connect,
    ) -> None:
        with pytest.raises(dbapi.InterfaceError):
            maybe_await(
                connect_method(
                    "localhost:2136",  # type: ignore
                    database="/local666",  # type: ignore
                )
            )

        cur = connection.cursor()

        with suppress(dbapi.DatabaseError):
            maybe_await(cur.execute_scheme("DROP TABLE test"))

        with pytest.raises(dbapi.DataError):
            maybe_await(cur.execute("SELECT 18446744073709551616"))

        with pytest.raises(dbapi.DataError):
            maybe_await(cur.execute("SELECT * FROM 拉屎"))

        with pytest.raises(dbapi.DataError):
            maybe_await(cur.execute("SELECT floor(5 / 2)"))

        with pytest.raises(dbapi.ProgrammingError):
            maybe_await(cur.execute("SELECT * FROM test"))

        maybe_await(
            cur.execute_scheme("CREATE TABLE test(id Int64, PRIMARY KEY (id))")
        )

        maybe_await(cur.execute("INSERT INTO test(id) VALUES(1)"))

        with pytest.raises(dbapi.IntegrityError):
            maybe_await(cur.execute("INSERT INTO test(id) VALUES(1)"))

        maybe_await(cur.execute_scheme("DROP TABLE test"))
        maybe_await(cur.close())

    def _test_native_parameters_require_dict(
        self, connection: dbapi.Connection
    ) -> None:
        cursor = connection.cursor()
        for method in (cursor.execute, cursor.execute_scheme):
            for parameters in ([1], (1,), [], ()):
                with pytest.raises(
                    dbapi.ProgrammingError, match="parameters must be a dict"
                ):
                    maybe_await(method("SELECT 1", parameters))

        maybe_await(cursor.execute("SELECT 1"))
        assert cursor.fetchone() == (1,)
        maybe_await(cursor.close())

    def _test_bulk_upsert(
        self, connection: dbapi.Connection, rows_type: type
    ) -> None:
        cursor = connection.cursor()
        with suppress(dbapi.DatabaseError):
            maybe_await(cursor.execute_scheme("DROP TABLE pet"))

        maybe_await(
            cursor.execute_scheme(
                """
            CREATE TABLE pet (
            pet_id INT,
            name TEXT NOT NULL,
            pet_type TEXT NOT NULL,
            birth_date TEXT NOT NULL,
            owner TEXT NOT NULL,
            PRIMARY KEY (pet_id)
            );
            """
            )
        )

        column_types = (
            ydb.BulkUpsertColumns()
            .add_column("pet_id", ydb.OptionalType(ydb.PrimitiveType.Int32))
            .add_column("name", ydb.PrimitiveType.Utf8)
            .add_column("pet_type", ydb.PrimitiveType.Utf8)
            .add_column("birth_date", ydb.PrimitiveType.Utf8)
            .add_column("owner", ydb.PrimitiveType.Utf8)
        )

        rows = [
            {
                "pet_id": 3,
                "name": "Lester",
                "pet_type": "Hamster",
                "birth_date": "2020-06-23",
                "owner": "Lily",
            },
            {
                "pet_id": 4,
                "name": "Quincy",
                "pet_type": "Parrot",
                "birth_date": "2013-08-11",
                "owner": "Anne",
            },
        ]

        maybe_await(
            connection.bulk_upsert("pet", rows_type(rows), column_types)
        )

        maybe_await(cursor.execute("SELECT * FROM pet"))
        assert cursor.rowcount == 2

        maybe_await(cursor.execute_scheme("DROP TABLE pet"))

    def _test_error_with_interactive_tx(
        self,
        connection: dbapi.Connection,
    ) -> None:
        cur = connection.cursor()
        maybe_await(
            cur.execute_scheme(
                """
            DROP TABLE IF EXISTS test;
            CREATE TABLE test (
            id Int64 NOT NULL,
            val Int64,
            PRIMARY KEY(id)
            )
            """
            )
        )

        connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
        maybe_await(connection.begin())

        cur = connection.cursor()
        maybe_await(cur.execute("INSERT INTO test(id, val) VALUES (1,1)"))
        with pytest.raises(dbapi.Error):
            maybe_await(cur.execute("INSERT INTO test(id, val) VALUES (1,1)"))

        maybe_await(
            cur.execute_scheme(
                """
                DROP TABLE IF EXISTS test;
                """
            )
        )

        maybe_await(cur.close())
        maybe_await(connection.rollback())

    def _test_get_view_names(
        self,
        connection: dbapi.Connection,
    ) -> None:
        cur = connection.cursor()

        maybe_await(
            cur.execute_scheme(
                """
                DROP VIEW if exists test_view;
                """
            )
        )

        res = maybe_await(connection.get_view_names())

        assert len(res) == 0

        maybe_await(
            cur.execute_scheme(
                """
                CREATE VIEW test_view WITH (security_invoker = TRUE) as (
                    select 1 as res
                );
                """
            )
        )

        res = maybe_await(connection.get_view_names())

        assert len(res) == 1
        assert res[0] == "test_view"

        maybe_await(
            cur.execute_scheme(
                """
                DROP VIEW test_view;
                """
            )
        )

        maybe_await(cur.close())

    def _test_get_table_names(
        self,
        connection: dbapi.Connection,
    ) -> None:
        cur = connection.cursor()

        row_table_name = "test_table_names_row"
        column_table_name = "test_table_names_column"

        maybe_await(
            cur.execute_scheme(
                f"""
                DROP TABLE if exists {row_table_name};
                DROP TABLE if exists {column_table_name};
                """
            )
        )

        res = maybe_await(connection.get_table_names())

        assert len(res) == 0

        maybe_await(
            cur.execute_scheme(
                f"""
                CREATE TABLE {row_table_name} (
                    id Utf8 NOT NULL,
                    PRIMARY KEY(id)
                );
                CREATE TABLE {column_table_name} (
                    id Utf8 NOT NULL,
                    PRIMARY KEY(id)
                ) WITH (STORE = COLUMN);
                """
            )
        )

        res = maybe_await(connection.get_table_names())

        assert len(res) == 2
        assert row_table_name in res
        assert column_table_name in res

        maybe_await(
            cur.execute_scheme(
                f"""
                DROP TABLE {row_table_name};
                DROP TABLE {column_table_name};
                """
            )
        )

        maybe_await(cur.close())


class TestConnection(BaseDBApiTestSuit):
    def test_connection_lifecycle(self, connection: dbapi.Connection) -> None:
        self._check_connection_lifecycle(connection)

    def test_buffered_parameter_error(
        self, connection: dbapi.Connection
    ) -> None:
        self._check_buffered_parameter_error(connection)

    @pytest.mark.parametrize("stream", [False, True])
    def test_execute_scheme_native_bindings_on_pyformat_connection(
        self, connection_kwargs: dict, stream: bool
    ) -> None:
        connection = dbapi.connect(**connection_kwargs, pyformat=True)
        try:
            with connection.cursor(stream_results=stream) as cursor:
                cursor.execute_scheme(
                    "DECLARE $value AS Int64; SELECT $value AS value",
                    {"$value": ydb.TypedValue(42, ydb.PrimitiveType.Int64)},
                )
                assert cursor.fetchall() == [(42,)]
                cursor.execute_scheme("SELECT '100% and 100%%' AS value", {})
                assert cursor.fetchall() == [(b"100% and 100%%",)]
        finally:
            connection.close()

    def test_begin_with_active_stream_preserves_guard_error(
        self, connection: dbapi.Connection
    ) -> None:
        connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
        connection.begin()
        with connection.cursor(stream_results=True) as cursor:
            cursor.execute("SELECT 1")
            with pytest.raises(dbapi.ProgrammingError):
                connection.begin()
        connection.rollback()

    @pytest.fixture
    def connection(
        self, connection_kwargs: dict
    ) -> Generator[dbapi.Connection]:
        conn = dbapi.connect(**connection_kwargs)  # ignore: typing
        try:
            yield conn
        finally:
            conn.close()

    def test_connect_with_custom_driver_config_kwargs(
        self, connection_kwargs: dict
    ) -> None:
        connection_kwargs["driver_config_kwargs"] = {
            "grpc_keep_alive_timeout": 777,
        }
        connection = dbapi.connect(**connection_kwargs)
        assert connection._driver._driver_config.grpc_keep_alive_timeout == 777
        connection.close()

    def test_connect_with_driver_option_as_keyword(
        self, connection_kwargs: dict
    ) -> None:
        connection = dbapi.connect(
            **connection_kwargs, grpc_keep_alive_timeout=777
        )
        assert connection._driver._driver_config.grpc_keep_alive_timeout == 777
        connection.close()

    def test_connect_with_driver_option_as_string(
        self, connection_kwargs: dict
    ) -> None:
        # How a SQLAlchemy URL query parameter arrives.
        connection = dbapi.connect(
            **connection_kwargs, disable_discovery="false"
        )
        assert connection._driver._driver_config.disable_discovery is False
        connection.close()

    @pytest.mark.parametrize(
        ("isolation_level", "read_only"),
        [
            (dbapi.IsolationLevel.SERIALIZABLE, False),
            (dbapi.IsolationLevel.AUTOCOMMIT, False),
            (dbapi.IsolationLevel.ONLINE_READONLY, True),
            (dbapi.IsolationLevel.ONLINE_READONLY_INCONSISTENT, True),
            (dbapi.IsolationLevel.STALE_READONLY, True),
            (dbapi.IsolationLevel.SNAPSHOT_READONLY, True),
            (dbapi.IsolationLevel.SNAPSHOT_READWRITE, False),
        ],
    )
    def test_isolation_level_read_only(
        self,
        isolation_level: str,
        read_only: bool,
        connection: dbapi.Connection,
    ) -> None:
        self._test_isolation_level_read_only(
            connection, isolation_level, read_only
        )

    @pytest.mark.parametrize(
        ("isolation_level"),
        [
            (dbapi.IsolationLevel.SERIALIZABLE),
            (dbapi.IsolationLevel.AUTOCOMMIT),
            (dbapi.IsolationLevel.ONLINE_READONLY),
            (dbapi.IsolationLevel.ONLINE_READONLY_INCONSISTENT),
            (dbapi.IsolationLevel.STALE_READONLY),
            (dbapi.IsolationLevel.SNAPSHOT_READONLY),
            (dbapi.IsolationLevel.SNAPSHOT_READWRITE),
        ],
    )
    def test_commit_rollback_after_begin(
        self,
        isolation_level: str,
        connection: dbapi.Connection,
    ) -> None:
        self._test_commit_rollback_after_begin(connection, isolation_level)

    def test_close_releases_session_after_rollback_error(
        self, connection: dbapi.Connection
    ) -> None:
        self._test_close_releases_session_after_rollback_error(connection)

    def test_cursor_created_before_begin_uses_transaction(
        self, connection: dbapi.Connection
    ) -> None:
        self._test_cursor_created_before_begin_uses_transaction(connection)

    def test_cursor_is_reusable_after_commit(
        self, connection: dbapi.Connection
    ) -> None:
        self._test_cursor_is_reusable_after_commit(connection)

    def test_connection(self, connection: dbapi.Connection) -> None:
        self._test_connection(connection)

    def test_cursor_raw_query(self, connection: dbapi.Connection) -> None:
        self._test_cursor_raw_query(connection)

    def test_cursor_pyformat_query(self, connection_kwargs: dict) -> None:
        connection = dbapi.connect(**{**connection_kwargs, "pyformat": True})
        try:
            self._test_cursor_pyformat_query(connection)
        finally:
            connection.close()

    def test_errors(self, connection: dbapi.Connection) -> None:
        self._test_errors(connection)

    def test_native_parameters_require_dict(
        self, connection: dbapi.Connection
    ) -> None:
        self._test_native_parameters_require_dict(connection)

    @pytest.mark.parametrize("rows_type", [list, tuple])
    def test_bulk_upsert(
        self, connection: dbapi.Connection, rows_type: type
    ) -> None:
        self._test_bulk_upsert(connection, rows_type)

    def test_errors_with_interactive_tx(
        self, connection: dbapi.Connection
    ) -> None:
        self._test_error_with_interactive_tx(connection)

    def test_get_view_names(self, connection: dbapi.Connection) -> None:
        self._test_get_view_names(connection)

    def test_get_table_names(self, connection: dbapi.Connection) -> None:
        self._test_get_table_names(connection)

    def test_stream_cursor_fetch(self, connection: dbapi.Connection) -> None:
        self._test_stream_cursor_fetch(connection)

    def test_stream_cursor_interactive_transaction_guard(
        self, connection: dbapi.Connection
    ) -> None:
        self._test_stream_cursor_interactive_transaction_guard(connection)


class TestAsyncConnection(BaseDBApiTestSuit):
    @pytest.mark.asyncio
    async def test_connection_lifecycle(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(self._check_connection_lifecycle, connection)

    @pytest.mark.asyncio
    async def test_buffered_parameter_error(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(self._check_buffered_parameter_error, connection)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("interactive", [False, True])
    async def test_cancel_buffered_query(
        self,
        connection: dbapi.AsyncConnection,
        monkeypatch: pytest.MonkeyPatch,
        interactive: bool,
    ) -> None:
        if interactive:
            connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
            await connection.begin()
        cursor = connection.cursor()
        reading = asyncio.Event()

        async def blocked_read(_: AsyncResponseContextIterator) -> None:
            reading.set()
            await asyncio.Future()

        with monkeypatch.context() as patch:
            patch.setattr(
                AsyncResponseContextIterator, "__anext__", blocked_read
            )
            task = asyncio.create_task(cursor.execute("SELECT 1"))
            await asyncio.wait_for(reading.wait(), timeout=5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert connection._tx_context is None
        await cursor.execute("SELECT 42")
        assert cursor.fetchone() == (42,)
        cursor.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stream", [False, True])
    async def test_execute_scheme_native_bindings_on_pyformat_connection(
        self, connection_kwargs: dict, stream: bool
    ) -> None:
        connection = await dbapi.async_connect(
            **connection_kwargs, pyformat=True
        )
        try:
            async with connection.cursor(stream_results=stream) as cursor:
                await cursor.execute_scheme(
                    "DECLARE $value AS Int64; SELECT $value AS value",
                    {"$value": ydb.TypedValue(42, ydb.PrimitiveType.Int64)},
                )
                rows = cursor.fetchall()
                assert (await rows if iscoroutine(rows) else rows) == [(42,)]
                await cursor.execute_scheme(
                    "SELECT '100% and 100%%' AS value", {}
                )
                rows = cursor.fetchall()
                assert (await rows if iscoroutine(rows) else rows) == [
                    (b"100% and 100%%",)
                ]
        finally:
            await connection.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("first_read", [True, False])
    async def test_cancel_transaction_read(
        self,
        connection: dbapi.AsyncConnection,
        monkeypatch: pytest.MonkeyPatch,
        first_read: bool,
    ) -> None:
        connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
        await connection.begin()
        async with connection.cursor(stream_results=True) as cursor:
            if not first_read:
                await cursor.execute("SELECT 1; SELECT 2")
                with pytest.raises(dbapi.ProgrammingError):
                    await connection.begin()
            reading = asyncio.Event()

            async def blocked_read(_: AsyncResponseContextIterator) -> None:
                reading.set()
                await asyncio.Future()

            with monkeypatch.context() as patch:
                patch.setattr(
                    AsyncResponseContextIterator, "__anext__", blocked_read
                )
                operation = (
                    cursor.execute("SELECT 1")
                    if first_read
                    else cursor.fetchall()
                )
                task = asyncio.create_task(operation)
                await asyncio.wait_for(reading.wait(), timeout=5)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

            assert connection._session is None
            assert connection._tx_context is None
            await connection.rollback()
            await cursor.execute("SELECT 42")
            assert await cursor.fetchall() == [(42,)]

    @pytest.mark.asyncio
    async def test_cancel_close_streams_in_transaction(
        self,
        connection: dbapi.AsyncConnection,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        connection.set_isolation_level(dbapi.IsolationLevel.SERIALIZABLE)
        await connection.begin()
        async with connection.cursor(stream_results=True) as cursor:
            await cursor.execute("SELECT 1; SELECT 2")
            reading = asyncio.Event()

            async def blocked_read(_: AsyncResponseContextIterator) -> None:
                reading.set()
                await asyncio.Future()

            with monkeypatch.context() as patch:
                patch.setattr(
                    AsyncResponseContextIterator, "__anext__", blocked_read
                )
                task = asyncio.create_task(connection.close_streams())
                await asyncio.wait_for(reading.wait(), timeout=5)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

            assert cursor.is_closed
            assert connection._session is None
            assert connection._tx_context is None
            await connection.rollback()

    @pytest.mark.asyncio
    async def test_cancel_connection_close_releases_all_streams(
        self,
        connection: dbapi.AsyncConnection,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pool = connection._session_pool
        shared = await dbapi.async_connect(ydb_session_pool=pool)
        cursors = [shared.cursor(stream_results=True) for _ in range(2)]
        try:
            for cursor in cursors:
                await cursor.execute("SELECT 1")
            first = next(iter(shared._active_stream_cursors))
            first_session = first._session_owner
            releasing = asyncio.Event()
            finish_release = asyncio.Event()
            release = pool.release

            async def blocked_release(session: ydb.aio.QuerySession) -> None:
                if session is first_session:
                    releasing.set()
                    await finish_release.wait()
                await release(session)

            with monkeypatch.context() as patch:
                patch.setattr(pool, "release", blocked_release)
                task = asyncio.create_task(shared.close())
                await asyncio.wait_for(releasing.wait(), timeout=5)
                task.cancel()
                finish_release.set()
                with pytest.raises(asyncio.CancelledError):
                    await task

            await shared.close()
            assert all(cursor.is_closed for cursor in cursors)
            assert not shared._active_stream_cursors
        finally:
            for cursor in cursors:
                await cursor.close()
            await shared.close()

    @pytest_asyncio.fixture
    async def connection(
        self, connection_kwargs: dict
    ) -> AsyncGenerator[dbapi.AsyncConnection]:
        def connect() -> dbapi.AsyncConnection:
            return maybe_await(dbapi.async_connect(**connection_kwargs))

        conn = await greenlet_spawn(connect)
        try:
            yield conn
        finally:

            def close() -> None:
                maybe_await(conn.close())

            await greenlet_spawn(close)

    @pytest.mark.asyncio
    async def test_connect_with_custom_driver_config_kwargs(
        self, connection_kwargs: dict
    ) -> None:
        connection_kwargs["driver_config_kwargs"] = {
            "grpc_keep_alive_timeout": 777,
        }
        connection = await dbapi.async_connect(**connection_kwargs)
        assert connection._driver._driver_config.grpc_keep_alive_timeout == 777
        await connection.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("isolation_level", "read_only"),
        [
            (dbapi.IsolationLevel.SERIALIZABLE, False),
            (dbapi.IsolationLevel.AUTOCOMMIT, False),
            (dbapi.IsolationLevel.ONLINE_READONLY, True),
            (dbapi.IsolationLevel.ONLINE_READONLY_INCONSISTENT, True),
            (dbapi.IsolationLevel.STALE_READONLY, True),
            (dbapi.IsolationLevel.SNAPSHOT_READONLY, True),
            (dbapi.IsolationLevel.SNAPSHOT_READWRITE, False),
        ],
    )
    async def test_isolation_level_read_only(
        self,
        isolation_level: str,
        read_only: bool,
        connection: dbapi.AsyncConnection,
    ) -> None:
        await greenlet_spawn(
            self._test_isolation_level_read_only,
            connection,
            isolation_level,
            read_only,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("isolation_level"),
        [
            (dbapi.IsolationLevel.SERIALIZABLE),
            (dbapi.IsolationLevel.AUTOCOMMIT),
            (dbapi.IsolationLevel.ONLINE_READONLY),
            (dbapi.IsolationLevel.ONLINE_READONLY_INCONSISTENT),
            (dbapi.IsolationLevel.STALE_READONLY),
            (dbapi.IsolationLevel.SNAPSHOT_READONLY),
            (dbapi.IsolationLevel.SNAPSHOT_READWRITE),
        ],
    )
    async def test_commit_rollback_after_begin(
        self,
        isolation_level: str,
        connection: dbapi.AsyncConnection,
    ) -> None:
        await greenlet_spawn(
            self._test_commit_rollback_after_begin, connection, isolation_level
        )

    @pytest.mark.asyncio
    async def test_close_releases_session_after_rollback_error(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(
            self._test_close_releases_session_after_rollback_error, connection
        )

    @pytest.mark.asyncio
    async def test_cursor_created_before_begin_uses_transaction(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(
            self._test_cursor_created_before_begin_uses_transaction, connection
        )

    @pytest.mark.asyncio
    async def test_cursor_is_reusable_after_commit(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(
            self._test_cursor_is_reusable_after_commit, connection
        )

    @pytest.mark.asyncio
    async def test_connection(self, connection: dbapi.AsyncConnection) -> None:
        await greenlet_spawn(self._test_connection, connection)

    @pytest.mark.asyncio
    async def test_cursor_raw_query(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(self._test_cursor_raw_query, connection)

    @pytest.mark.asyncio
    async def test_cursor_pyformat_query(
        self,
        connection_kwargs: dict,
    ) -> None:
        connection = await dbapi.async_connect(
            **{**connection_kwargs, "pyformat": True}
        )
        try:
            await greenlet_spawn(self._test_cursor_pyformat_query, connection)
        finally:
            await connection.close()

    @pytest.mark.asyncio
    async def test_errors(self, connection: dbapi.AsyncConnection) -> None:
        await greenlet_spawn(self._test_errors, connection)

    @pytest.mark.asyncio
    async def test_native_parameters_require_dict(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(
            self._test_native_parameters_require_dict, connection
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("rows_type", [list, tuple])
    async def test_bulk_upsert(
        self, connection: dbapi.AsyncConnection, rows_type: type
    ) -> None:
        await greenlet_spawn(self._test_bulk_upsert, connection, rows_type)

    @pytest.mark.asyncio
    async def test_errors_with_interactive_tx(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(self._test_error_with_interactive_tx, connection)

    @pytest.mark.asyncio
    async def test_get_view_names(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(self._test_get_view_names, connection)

    @pytest.mark.asyncio
    async def test_get_table_names(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(self._test_get_table_names, connection)

    @pytest.mark.asyncio
    async def test_stream_cursor_fetch(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(self._test_stream_cursor_fetch, connection)

    @pytest.mark.asyncio
    async def test_stream_cursor_interactive_transaction_guard(
        self, connection: dbapi.AsyncConnection
    ) -> None:
        await greenlet_spawn(
            self._test_stream_cursor_interactive_transaction_guard,
            connection,
        )
