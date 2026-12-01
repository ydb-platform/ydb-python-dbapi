from __future__ import annotations

import asyncio
import functools
import posixpath
from abc import ABC
from abc import abstractmethod
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Sequence
from contextlib import contextmanager
from enum import Enum
from inspect import iscoroutinefunction
from typing import Any
from typing import Literal
from typing import NamedTuple
from typing import overload

import ydb
from ydb import QuerySessionPool as SessionPool
from ydb import QueryTxContext as TxContext
from ydb.aio import QuerySessionPool as AsyncSessionPool
from ydb.aio import QueryTxContext as AsyncTxContext
from ydb.retries import retry_operation_async
from ydb.retries import retry_operation_sync

from .cursors import AsyncCursor
from .cursors import AsyncStreamCursor
from .cursors import Cursor
from .cursors import StreamCursor
from .cursors import _complete_cleanup
from .errors import InterfaceError
from .errors import InternalError
from .errors import NotSupportedError
from .errors import ProgrammingError
from .utils import CursorStatus
from .utils import handle_ydb_errors
from .utils import maybe_get_current_trace_id
from .utils import prepare_credentials
from .utils import prepare_driver_config_kwargs
from .version import VERSION


class IsolationLevel(str, Enum):
    SERIALIZABLE = "SERIALIZABLE"
    ONLINE_READONLY = "ONLINE READONLY"
    ONLINE_READONLY_INCONSISTENT = "ONLINE READONLY INCONSISTENT"
    STALE_READONLY = "STALE READONLY"
    SNAPSHOT_READONLY = "SNAPSHOT READONLY"
    SNAPSHOT_READWRITE = "SNAPSHOT READWRITE"
    AUTOCOMMIT = "AUTOCOMMIT"


class _IsolationSettings(NamedTuple):
    ydb_mode: ydb.BaseQueryTxMode
    interactive: bool


_ydb_isolation_settings_map = {
    IsolationLevel.AUTOCOMMIT: _IsolationSettings(
        ydb.QuerySerializableReadWrite(), interactive=False
    ),
    IsolationLevel.SERIALIZABLE: _IsolationSettings(
        ydb.QuerySerializableReadWrite(), interactive=True
    ),
    IsolationLevel.ONLINE_READONLY: _IsolationSettings(
        ydb.QueryOnlineReadOnly(), interactive=False
    ),
    IsolationLevel.ONLINE_READONLY_INCONSISTENT: _IsolationSettings(
        ydb.QueryOnlineReadOnly().with_allow_inconsistent_reads(),
        interactive=False,
    ),
    IsolationLevel.STALE_READONLY: _IsolationSettings(
        ydb.QueryStaleReadOnly(), interactive=False
    ),
    IsolationLevel.SNAPSHOT_READONLY: _IsolationSettings(
        ydb.QuerySnapshotReadOnly(), interactive=True
    ),
    IsolationLevel.SNAPSHOT_READWRITE: _IsolationSettings(
        ydb.QuerySnapshotReadWrite(), interactive=True
    ),
}


def _open_sdk_operation(func: Callable) -> Callable:
    """Check the DB-API lifecycle before translating SDK exceptions."""
    operation = handle_ydb_errors(func)
    if iscoroutinefunction(func):

        @functools.wraps(func)
        async def async_call(
            self: BaseConnection, *args: Any, **kwargs: Any
        ) -> Any:
            self._raise_if_closed()
            return await operation(self, *args, **kwargs)

        return async_call

    @functools.wraps(func)
    def call(self: BaseConnection, *args: Any, **kwargs: Any) -> Any:
        self._raise_if_closed()
        return operation(self, *args, **kwargs)

    return call


class BaseConnection(ABC):
    _closed = False
    _begin_pending = False

    def _raise_if_closed(self) -> None:
        if self._closed:
            raise InterfaceError("Connection is closed.")

    @contextmanager
    def _starting_transaction(self) -> Generator[None, None, None]:
        self._raise_if_closed()
        if self._begin_pending or self._tx_context is not None:
            raise ProgrammingError("A transaction is already active.")
        self._begin_pending = True
        try:
            yield
        finally:
            self._begin_pending = False

    def __init__(
        self,
        host: str = "",
        port: int | str = "",
        database: str = "",
        ydb_table_path_prefix: str = "",
        protocol: str | None = None,
        credentials: ydb.Credentials | dict | str | None = None,
        ydb_session_pool: SessionPool | AsyncSessionPool | None = None,
        root_certificates_path: str | None = None,
        root_certificates: bytes | None = None,
        driver_config_kwargs: dict | None = None,
        pyformat: bool = False,
        **kwargs: Any,
    ) -> None:
        protocol = protocol if protocol else "grpc"
        self.endpoint = f"{protocol}://{host}:{port}"
        self.credentials = prepare_credentials(credentials)
        self.database = database
        self.table_path_prefix = ydb_table_path_prefix
        self.pyformat = pyformat

        self.connection_kwargs: dict = kwargs

        # Reserved for SDK integrations rather than a user-facing option,
        # so it is taken out untouched before the remaining keywords are
        # validated as driver ones.
        _additional_sdk_headers: tuple[str, ...] = ()
        if "_additional_sdk_headers" in kwargs:
            val = kwargs.pop("_additional_sdk_headers")
            if isinstance(val, tuple):
                _additional_sdk_headers = val

        if "auth_token" in kwargs and self.credentials is not None:
            msg = (
                "Both credentials and auth_token are set: auth_token "
                "would silently override credentials."
            )
            raise ProgrammingError(msg)

        driver_config_kwargs = prepare_driver_config_kwargs(
            driver_config_kwargs, kwargs
        )

        self._shared_session_pool: bool = False

        self._tx_context: TxContext | AsyncTxContext | None = None
        self._tx_mode: ydb.BaseQueryTxMode = ydb.QuerySerializableReadWrite()
        self.interactive_transaction: bool = False

        if ydb_session_pool is not None:
            if driver_config_kwargs:
                names = ", ".join(sorted(driver_config_kwargs))
                msg = (
                    f"Driver option(s) {names} cannot be applied: "
                    "ydb_session_pool comes with its own driver. "
                    "Configure the driver before creating the pool."
                )
                raise ProgrammingError(msg)

            self._shared_session_pool = True
            self._session_pool = ydb_session_pool
            settings = self._get_client_settings()
            self._session_pool._query_client_settings = settings
            self._driver = self._session_pool._driver
        else:
            if root_certificates is None:
                root_certificates = ydb.load_ydb_root_certificate(
                    root_certificates_path
                )

            framework_headers = (
                f"ydb-dbapi/{VERSION}",
                *_additional_sdk_headers,
            )

            driver_config = ydb.DriverConfig(
                endpoint=self.endpoint,
                database=self.database,
                credentials=self.credentials,
                query_client_settings=self._get_client_settings(),
                root_certificates=root_certificates,
                _additional_sdk_headers=framework_headers,
                **driver_config_kwargs,
            )
            self._session_pool = self._create_session_pool(driver_config)
            self._driver = self._session_pool._driver

        self._session: ydb.QuerySession | ydb.aio.QuerySession | None = None
        self.request_settings: ydb.BaseRequestSettings = (
            ydb.BaseRequestSettings()
        )
        self.retry_settings: ydb.RetrySettings = ydb.RetrySettings()

    @abstractmethod
    def _create_session_pool(
        self, driver_config: ydb.DriverConfig
    ) -> SessionPool | AsyncSessionPool:
        raise NotImplementedError

    def set_isolation_level(self, isolation_level: IsolationLevel) -> None:
        if self._tx_context and self._tx_context.tx_id:
            raise InternalError(
                "Failed to set transaction mode: transaction is already began"
            )

        ydb_isolation_settings = _ydb_isolation_settings_map[isolation_level]

        self._tx_mode = ydb_isolation_settings.ydb_mode
        self.interactive_transaction = ydb_isolation_settings.interactive

    def get_isolation_level(self) -> str:
        if self._tx_mode.name == ydb.QuerySerializableReadWrite().name:
            if self.interactive_transaction:
                return IsolationLevel.SERIALIZABLE
            return IsolationLevel.AUTOCOMMIT
        if isinstance(self._tx_mode, ydb.QueryOnlineReadOnly):
            if self._tx_mode.allow_inconsistent_reads:
                return IsolationLevel.ONLINE_READONLY_INCONSISTENT
            return IsolationLevel.ONLINE_READONLY
        if self._tx_mode.name == ydb.QueryStaleReadOnly().name:
            return IsolationLevel.STALE_READONLY
        if self._tx_mode.name == ydb.QuerySnapshotReadOnly().name:
            return IsolationLevel.SNAPSHOT_READONLY
        msg = f"{self._tx_mode.name} is not supported"
        raise NotSupportedError(msg)

    def set_ydb_request_settings(self, value: ydb.BaseRequestSettings) -> None:
        self.request_settings = value

    def get_ydb_request_settings(self) -> ydb.BaseRequestSettings:
        return self.request_settings

    def set_ydb_retry_settings(self, value: ydb.RetrySettings) -> None:
        self.retry_settings = value

    def get_ydb_retry_settings(self) -> ydb.RetrySettings:
        return self.retry_settings

    def _get_request_settings(self) -> ydb.BaseRequestSettings:
        settings = self.request_settings.make_copy()

        if self.request_settings.trace_id is None:
            settings = settings.with_trace_id(maybe_get_current_trace_id())

        return settings

    def _get_client_settings(self) -> ydb.QueryClientSettings:
        return (
            ydb.QueryClientSettings()
            .with_native_date_in_result_sets(True)
            .with_native_datetime_in_result_sets(True)
            .with_native_timestamp_in_result_sets(True)
            .with_native_interval_in_result_sets(True)
            .with_native_json_in_result_sets(False)
        )


class Connection(BaseConnection):
    _driver_cls = ydb.Driver
    _pool_cls = ydb.QuerySessionPool
    _cursor_cls = Cursor
    _driver: ydb.Driver
    _session_pool: SessionPool
    _session: ydb.QuerySession | None
    _tx_context: TxContext | None
    _stream_cursor_cls = StreamCursor

    def __init__(
        self,
        host: str = "",
        port: int | str = "",
        database: str = "",
        ydb_table_path_prefix: str = "",
        protocol: str | None = None,
        credentials: ydb.Credentials | dict | str | None = None,
        ydb_session_pool: SessionPool | None = None,
        root_certificates_path: str | None = None,
        root_certificates: bytes | None = None,
        driver_config_kwargs: dict | None = None,
        pyformat: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            host=host,
            port=port,
            database=database,
            ydb_table_path_prefix=ydb_table_path_prefix,
            protocol=protocol,
            credentials=credentials,
            ydb_session_pool=ydb_session_pool,
            root_certificates_path=root_certificates_path,
            root_certificates=root_certificates,
            driver_config_kwargs=driver_config_kwargs,
            pyformat=pyformat,
            **kwargs,
        )
        self._current_cursor: Cursor | StreamCursor | None = None
        self._active_stream_cursors: set[StreamCursor] = set()

    def _create_session_pool(
        self, driver_config: ydb.DriverConfig
    ) -> SessionPool:
        driver = self._driver_cls(driver_config)
        return self._pool_cls(driver, size=5)

    @overload
    def cursor(self, stream_results: Literal[False] = False) -> Cursor: ...

    @overload
    def cursor(self, stream_results: Literal[True]) -> StreamCursor: ...

    @overload
    def cursor(self, stream_results: bool) -> Cursor | StreamCursor: ...

    def cursor(self, stream_results: bool = False) -> Cursor | StreamCursor:
        self._raise_if_closed()
        cursor_cls = (
            self._stream_cursor_cls if stream_results else self._cursor_cls
        )
        return cursor_cls(
            connection=self,
            session_pool=self._session_pool,
            tx_mode=self._tx_mode,
            table_path_prefix=self.table_path_prefix,
            request_settings=self.request_settings,
            retry_settings=self.retry_settings,
            pyformat=self.pyformat,
        )

    def wait_ready(self, timeout: int = 10) -> None:
        self._raise_if_closed()
        try:
            self._driver.wait(timeout, fail_fast=True)
        except ydb.Error as e:
            raise InterfaceError(e.message, original_error=e) from e
        except Exception as e:
            self._driver.stop()
            msg = (
                "Failed to connect to YDB, details "
                f"{self._driver.discovery_debug_details()}"
            )
            raise InterfaceError(msg) from e

    def begin(self) -> None:
        self._raise_if_current_cursor_running()
        with self._starting_transaction():
            self._begin()

    @handle_ydb_errors
    def _begin(self) -> None:
        if self.interactive_transaction:
            session = self._session_pool.acquire()
            try:
                self._tx_context = session.transaction(self._tx_mode)
            except BaseException:
                self._session_pool.release(session)
                raise
            self._session = session

    def commit(self) -> None:
        self._raise_if_closed()
        self._raise_if_current_cursor_running()
        try:
            self._commit()
        finally:
            self._clear_current_cursor()

    @handle_ydb_errors
    def _commit(self) -> None:
        if self._tx_context:
            settings = self._get_request_settings()
            self._tx_context.commit(settings=settings)
            self._tx_context = None
        if self._session:
            self._session_pool.release(self._session)
            self._session = None

    def rollback(self) -> None:
        self._raise_if_closed()
        self._raise_if_current_cursor_running()
        try:
            self._rollback()
        finally:
            self._clear_current_cursor()

    @handle_ydb_errors
    def _rollback(self) -> None:
        if self._tx_context:
            settings = self._get_request_settings()
            self._tx_context.rollback(settings=settings)
            self._tx_context = None
        if self._session:
            self._session_pool.release(self._session)
            self._session = None

    @staticmethod
    def _close_stream_cursor(cursor: StreamCursor) -> Exception | None:
        try:
            cursor.close()
        except Exception as exc:  # noqa: BLE001 - cleanup must continue
            return exc
        return None

    def close_streams(self) -> None:
        first_error: Exception | None = None
        for cursor in list(self._active_stream_cursors):
            error = self._close_stream_cursor(cursor)
            if first_error is None and error is not None:
                first_error = error
        self._active_stream_cursors.clear()
        self._clear_current_cursor()
        if first_error is not None:
            raise first_error

    @handle_ydb_errors
    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self.close_streams()
        finally:
            try:
                self._rollback()
            finally:
                self._tx_context = None

                if self._session:
                    self._session_pool.release(self._session)
                    self._session = None

                if not self._shared_session_pool:
                    self._session_pool.stop()
                    self._driver.stop()

    @_open_sdk_operation
    def describe(self, table_path: str) -> ydb.TableSchemeEntry:
        settings = self._get_request_settings()

        abs_table_path = posixpath.join(
            self.database, self.table_path_prefix, table_path
        )
        return self._driver.table_client.describe_table(
            abs_table_path,
            settings=settings,
        )

    @_open_sdk_operation
    def check_exists(self, table_path: str) -> bool:
        abs_table_path = posixpath.join(
            self.database, self.table_path_prefix, table_path
        )
        return self._check_path_exists(abs_table_path)

    @_open_sdk_operation
    def get_table_names(self) -> list[str]:
        abs_dir_path = posixpath.join(self.database, self.table_path_prefix)
        names = self._get_entity_names(
            abs_dir_path,
            [ydb.SchemeEntryType.TABLE, ydb.SchemeEntryType.COLUMN_TABLE],
        )
        return [posixpath.relpath(path, abs_dir_path) for path in names]

    @_open_sdk_operation
    def get_view_names(self) -> list[str]:
        abs_dir_path = posixpath.join(self.database, self.table_path_prefix)
        names = self._get_entity_names(
            abs_dir_path, [ydb.SchemeEntryType.VIEW]
        )
        return [posixpath.relpath(path, abs_dir_path) for path in names]

    def _check_path_exists(self, table_path: str) -> bool:
        try:
            settings = self._get_request_settings()

            def callee() -> None:
                self._driver.scheme_client.describe_path(
                    table_path, settings=settings
                )

            retry_operation_sync(callee)
        except ydb.SchemeError:
            return False
        else:
            return True

    def _get_entity_names(
        self, abs_dir_path: str, etypes: list[ydb.SchemeEntryType]
    ) -> list[str]:
        settings = self._get_request_settings()

        def callee() -> ydb.Directory:
            return self._driver.scheme_client.list_directory(
                abs_dir_path,
                settings=settings,
            )

        directory = retry_operation_sync(callee)
        result = []
        for child in directory.children:
            child_abs_path = posixpath.join(abs_dir_path, child.name)
            if child.type in etypes:
                result.append(child_abs_path)
            elif child.is_directory() and not child.name.startswith("."):
                result.extend(self._get_entity_names(child_abs_path, etypes))
        return result

    @_open_sdk_operation
    def bulk_upsert(
        self,
        table_name: str,
        rows: Sequence,
        column_types: ydb.BulkUpsertColumns,
    ) -> None:
        settings = self._get_request_settings()
        abs_table_path = posixpath.join(
            self.database, self.table_path_prefix, table_name
        )

        if not isinstance(rows, list):
            rows = list(rows)

        self._driver.table_client.bulk_upsert(
            abs_table_path,
            rows=rows,
            column_types=column_types,
            settings=settings,
        )

    @handle_ydb_errors
    def _invalidate_session(self) -> None:
        self._clear_current_cursor()
        if self._tx_context:
            self._tx_context = None
        if self._session:
            self._session_pool.release(self._session)
            self._session = None

    def _set_current_cursor(self, cursor: Cursor | StreamCursor) -> None:
        self._current_cursor = cursor

    def _clear_current_cursor(self, cursor: Cursor | None = None) -> None:
        if cursor is None or self._current_cursor is cursor:
            self._current_cursor = None

    def _register_stream_cursor(self, cursor: StreamCursor) -> None:
        self._active_stream_cursors.add(cursor)

    def _unregister_stream_cursor(self, cursor: StreamCursor) -> None:
        self._active_stream_cursors.discard(cursor)

    def _raise_if_current_cursor_running(
        self, cursor: Cursor | None = None
    ) -> None:
        if self._current_cursor is None or self._current_cursor is cursor:
            return
        if self._current_cursor._state != CursorStatus.running:
            return
        raise ProgrammingError(
            "Could not perform operation: a server-side cursor is still "
            "streaming results for the current transaction session."
        )


class AsyncConnection(BaseConnection):
    _driver_cls = ydb.aio.Driver
    _pool_cls = ydb.aio.QuerySessionPool
    _cursor_cls = AsyncCursor
    _driver: ydb.aio.Driver
    _session_pool: AsyncSessionPool
    _session: ydb.aio.QuerySession | None
    _tx_context: AsyncTxContext | None
    _stream_cursor_cls = AsyncStreamCursor

    def __init__(
        self,
        host: str = "",
        port: int | str = "",
        database: str = "",
        ydb_table_path_prefix: str = "",
        protocol: str | None = None,
        credentials: ydb.Credentials | dict | str | None = None,
        ydb_session_pool: AsyncSessionPool | None = None,
        root_certificates_path: str | None = None,
        root_certificates: bytes | None = None,
        driver_config_kwargs: dict | None = None,
        pyformat: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            host=host,
            port=port,
            database=database,
            ydb_table_path_prefix=ydb_table_path_prefix,
            protocol=protocol,
            credentials=credentials,
            ydb_session_pool=ydb_session_pool,
            root_certificates_path=root_certificates_path,
            root_certificates=root_certificates,
            driver_config_kwargs=driver_config_kwargs,
            pyformat=pyformat,
            **kwargs,
        )
        self._current_cursor: AsyncStreamCursor | None = None
        self._active_stream_cursors: set[AsyncStreamCursor] = set()

    def _create_session_pool(
        self, driver_config: ydb.DriverConfig
    ) -> AsyncSessionPool:
        driver = self._driver_cls(driver_config)
        return self._pool_cls(driver, size=5)

    @overload
    def cursor(
        self, stream_results: Literal[False] = False
    ) -> AsyncCursor: ...

    @overload
    def cursor(self, stream_results: Literal[True]) -> AsyncStreamCursor: ...

    @overload
    def cursor(
        self, stream_results: bool
    ) -> AsyncCursor | AsyncStreamCursor: ...

    def cursor(
        self, stream_results: bool = False
    ) -> AsyncCursor | AsyncStreamCursor:
        self._raise_if_closed()
        cursor_cls = (
            self._stream_cursor_cls if stream_results else self._cursor_cls
        )
        return cursor_cls(
            connection=self,
            session_pool=self._session_pool,
            tx_mode=self._tx_mode,
            table_path_prefix=self.table_path_prefix,
            request_settings=self.request_settings,
            retry_settings=self.retry_settings,
            pyformat=self.pyformat,
        )

    async def wait_ready(self, timeout: int = 10) -> None:
        self._raise_if_closed()
        try:
            await self._driver.wait(timeout, fail_fast=True)
        except ydb.Error as e:
            raise InterfaceError(e.message, original_error=e) from e
        except Exception as e:
            await self._driver.stop()
            msg = (
                "Failed to connect to YDB, details "
                f"{self._driver.discovery_debug_details()}"
            )
            raise InterfaceError(msg) from e

    async def begin(self) -> None:
        self._raise_if_current_cursor_running()
        with self._starting_transaction():
            await self._begin()

    @handle_ydb_errors
    async def _begin(self) -> None:
        if self.interactive_transaction:
            session = await self._session_pool.acquire()
            try:
                self._raise_if_closed()
                self._tx_context = session.transaction(self._tx_mode)
            except BaseException:
                await self._session_pool.release(session)
                raise
            self._session = session

    async def commit(self) -> None:
        self._raise_if_closed()
        self._raise_if_current_cursor_running()
        try:
            await self._commit()
        finally:
            self._clear_current_cursor()

    @handle_ydb_errors
    async def _commit(self) -> None:
        if self._tx_context:
            settings = self._get_request_settings()
            await self._tx_context.commit(settings=settings)
            self._tx_context = None
        if self._session:
            await self._session_pool.release(self._session)
            self._session = None

    async def rollback(self) -> None:
        self._raise_if_closed()
        self._raise_if_current_cursor_running()
        try:
            await self._rollback()
        finally:
            self._clear_current_cursor()

    @handle_ydb_errors
    async def _rollback(self) -> None:
        if self._tx_context:
            settings = self._get_request_settings()
            await self._tx_context.rollback(settings=settings)
            self._tx_context = None
        if self._session:
            await self._session_pool.release(self._session)
            self._session = None

    @staticmethod
    async def _close_stream_cursor(
        cursor: AsyncStreamCursor,
    ) -> Exception | None:
        try:
            await cursor.close()
        except Exception as exc:  # noqa: BLE001 - cleanup must continue
            return exc
        return None

    async def close_streams(self) -> None:
        first_error: Exception | None = None
        cancellation: asyncio.CancelledError | None = None
        for cursor in list(self._active_stream_cursors):
            try:
                error = await self._close_stream_cursor(cursor)
            except asyncio.CancelledError as exc:
                cancellation = exc
                continue
            if first_error is None and error is not None:
                first_error = error
        self._active_stream_cursors.clear()
        self._clear_current_cursor()
        if cancellation is not None:
            raise cancellation
        if first_error is not None:
            raise first_error

    @handle_ydb_errors
    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            await self.close_streams()
        finally:
            await _complete_cleanup(self._close_resources())

    async def _close_resources(self) -> None:
        try:
            await self._rollback()
        finally:
            self._tx_context = None

            if self._session:
                await self._session_pool.release(self._session)
                self._session = None

            if not self._shared_session_pool:
                await self._session_pool.stop()
                await self._driver.stop()

    @_open_sdk_operation
    async def describe(self, table_path: str) -> ydb.TableSchemeEntry:
        settings = self._get_request_settings()

        abs_table_path = posixpath.join(
            self.database, self.table_path_prefix, table_path
        )
        return await self._driver.table_client.describe_table(
            abs_table_path,
            settings=settings,
        )

    @_open_sdk_operation
    async def check_exists(self, table_path: str) -> bool:
        abs_table_path = posixpath.join(
            self.database, self.table_path_prefix, table_path
        )
        return await self._check_path_exists(abs_table_path)

    @_open_sdk_operation
    async def get_table_names(self) -> list[str]:
        abs_dir_path = posixpath.join(self.database, self.table_path_prefix)
        names = await self._get_entity_names(
            abs_dir_path,
            [ydb.SchemeEntryType.TABLE, ydb.SchemeEntryType.COLUMN_TABLE],
        )
        return [posixpath.relpath(path, abs_dir_path) for path in names]

    @_open_sdk_operation
    async def get_view_names(self) -> list[str]:
        abs_dir_path = posixpath.join(self.database, self.table_path_prefix)
        names = await self._get_entity_names(
            abs_dir_path,
            [ydb.SchemeEntryType.VIEW],
        )
        return [posixpath.relpath(path, abs_dir_path) for path in names]

    async def _check_path_exists(self, table_path: str) -> bool:
        try:
            settings = self._get_request_settings()

            async def callee() -> None:
                await self._driver.scheme_client.describe_path(
                    table_path,
                    settings=settings,
                )

            await retry_operation_async(callee)
        except ydb.SchemeError:
            return False
        else:
            return True

    async def _get_entity_names(
        self, abs_dir_path: str, etypes: list[ydb.SchemeEntryType]
    ) -> list[str]:
        settings = self._get_request_settings()

        async def callee() -> ydb.Directory:
            return await self._driver.scheme_client.list_directory(
                abs_dir_path,
                settings=settings,
            )

        directory = await retry_operation_async(callee)
        result = []
        for child in directory.children:
            child_abs_path = posixpath.join(abs_dir_path, child.name)
            if child.type in etypes:
                result.append(child_abs_path)
            elif child.is_directory() and not child.name.startswith("."):
                result.extend(
                    await self._get_entity_names(child_abs_path, etypes)
                )
        return result

    @_open_sdk_operation
    async def bulk_upsert(
        self,
        table_name: str,
        rows: Sequence,
        column_types: ydb.BulkUpsertColumns,
    ) -> None:
        settings = self._get_request_settings()
        abs_table_path = posixpath.join(
            self.database, self.table_path_prefix, table_name
        )

        if not isinstance(rows, list):
            rows = list(rows)

        await self._driver.table_client.bulk_upsert(
            abs_table_path,
            rows=rows,
            column_types=column_types,
            settings=settings,
        )

    @handle_ydb_errors
    async def _invalidate_session(self) -> None:
        self._clear_current_cursor()
        self._tx_context = None
        session = self._session
        self._session = None
        if session is not None:
            await self._session_pool.release(session)

    def _set_current_cursor(self, cursor: AsyncStreamCursor) -> None:
        self._current_cursor = cursor

    def _clear_current_cursor(
        self, cursor: AsyncStreamCursor | None = None
    ) -> None:
        if cursor is None or self._current_cursor is cursor:
            self._current_cursor = None

    def _register_stream_cursor(self, cursor: AsyncStreamCursor) -> None:
        self._active_stream_cursors.add(cursor)

    def _unregister_stream_cursor(self, cursor: AsyncStreamCursor) -> None:
        self._active_stream_cursors.discard(cursor)

    def _raise_if_current_cursor_running(
        self, cursor: AsyncStreamCursor | None = None
    ) -> None:
        if self._current_cursor is None or self._current_cursor is cursor:
            return
        if self._current_cursor._state != CursorStatus.running:
            return
        raise ProgrammingError(
            "Could not perform operation: a server-side cursor is still "
            "streaming results for the current transaction session."
        )


def connect(
    host: str = "",
    port: int | str = "",
    database: str = "",
    ydb_table_path_prefix: str = "",
    protocol: str | None = None,
    credentials: ydb.Credentials | dict | str | None = None,
    ydb_session_pool: SessionPool | None = None,
    root_certificates_path: str | None = None,
    root_certificates: bytes | None = None,
    driver_config_kwargs: dict | None = None,
    pyformat: bool = False,
    **kwargs: Any,
) -> Connection:
    conn = Connection(
        host=host,
        port=port,
        database=database,
        ydb_table_path_prefix=ydb_table_path_prefix,
        protocol=protocol,
        credentials=credentials,
        ydb_session_pool=ydb_session_pool,
        root_certificates_path=root_certificates_path,
        root_certificates=root_certificates,
        driver_config_kwargs=driver_config_kwargs,
        pyformat=pyformat,
        **kwargs,
    )
    conn.wait_ready()
    return conn


async def async_connect(
    host: str = "",
    port: int | str = "",
    database: str = "",
    ydb_table_path_prefix: str = "",
    protocol: str | None = None,
    credentials: ydb.Credentials | dict | str | None = None,
    ydb_session_pool: AsyncSessionPool | None = None,
    root_certificates_path: str | None = None,
    root_certificates: bytes | None = None,
    driver_config_kwargs: dict | None = None,
    pyformat: bool = False,
    **kwargs: Any,
) -> AsyncConnection:
    conn = AsyncConnection(
        host=host,
        port=port,
        database=database,
        ydb_table_path_prefix=ydb_table_path_prefix,
        protocol=protocol,
        credentials=credentials,
        ydb_session_pool=ydb_session_pool,
        root_certificates_path=root_certificates_path,
        root_certificates=root_certificates,
        driver_config_kwargs=driver_config_kwargs,
        pyformat=pyformat,
        **kwargs,
    )
    await conn.wait_ready()
    return conn
