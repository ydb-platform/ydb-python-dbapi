from __future__ import annotations

import functools
import itertools
from collections.abc import AsyncIterator
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Iterator
from collections.abc import Sequence
from inspect import iscoroutinefunction
from typing import TYPE_CHECKING
from typing import Any

import ydb

from .errors import DatabaseError
from .errors import InterfaceError
from .errors import ProgrammingError
from .utils import CursorStatus
from .utils import convert_query_parameters
from .utils import handle_ydb_errors
from .utils import maybe_get_current_trace_id

if TYPE_CHECKING:
    from typing_extensions import Self

    from .connections import AsyncConnection
    from .connections import Connection

    ParametersType = (
        dict[
            str,
            Any
            | tuple[Any, ydb.PrimitiveType | ydb.AbstractTypeBuilder]
            | ydb.TypedValue,
        ]
        | list[Any]
        | tuple[Any, ...]
    )


def _validate_pool_id(pool_id: str | None) -> None:
    if pool_id is None:
        return
    if not isinstance(pool_id, str) or not pool_id.strip():
        raise ProgrammingError("pool_id must be a non-blank string or None")
    try:
        pool_id.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ProgrammingError("pool_id must be encodable as UTF-8") from exc


def _get_column_type(type_obj: Any) -> str:
    return str(ydb.convert.type_to_native(type_obj))


def _as_ydb_parameters(parameters: ParametersType | None) -> dict | None:
    if parameters is not None and not isinstance(parameters, dict):
        raise ProgrammingError(
            "Native YDB parameters must be a dict. "
            "Use pyformat=True with execute() for positional parameters."
        )
    return parameters


def invalidate_cursor_on_ydb_error(func: Callable) -> Callable:
    if iscoroutinefunction(func):

        @functools.wraps(func)
        async def awrapper(
            self: AsyncCursor, *args: tuple, **kwargs: dict
        ) -> Any:
            try:
                return await func(self, *args, **kwargs)
            except ydb.Error:
                self._state = CursorStatus.finished
                await self._connection._invalidate_session()
                raise

        return awrapper

    @functools.wraps(func)
    def wrapper(self: Cursor, *args: tuple, **kwargs: dict) -> Any:
        try:
            return func(self, *args, **kwargs)
        except ydb.Error:
            self._state = CursorStatus.finished
            self._connection._invalidate_session()
            raise

    return wrapper


class BufferedCursor:
    def __init__(self) -> None:
        self.arraysize: int = 1
        self._rows: Iterator | None = None
        self._rows_count: int = -1
        self._description: list[tuple] | None = None
        self._state: CursorStatus = CursorStatus.ready

        self._table_path_prefix: str = ""

    @property
    def description(self) -> list[tuple] | None:
        return self._description

    @property
    def rowcount(self) -> int:
        return self._rows_count

    def setinputsizes(self) -> None:
        pass

    def setoutputsize(self) -> None:
        pass

    def _rows_iterable(
        self, result_set: ydb.convert.ResultSet
    ) -> Generator[tuple]:
        try:
            for row in result_set.rows:
                # returns tuple to be compatible with SqlAlchemy and because
                #  of this PEP to return a sequence:
                # https://www.python.org/dev/peps/pep-0249/#fetchmany
                yield row[::]
        except ydb.Error as e:
            raise DatabaseError(e.message, original_error=e) from e

    def _update_result_set(
        self,
        result_set: ydb.convert.ResultSet,
        replace_current: bool = True,
    ) -> None:
        self._update_description(result_set)

        new_rows_iter = self._rows_iterable(result_set)
        new_rows_count = len(result_set.rows) or -1

        if self._rows is None or replace_current:
            self._rows = new_rows_iter
            self._rows_count = new_rows_count
        else:
            self._rows = itertools.chain(self._rows, new_rows_iter)
            if new_rows_count != -1:
                if self._rows_count != -1:
                    self._rows_count += new_rows_count
                else:
                    self._rows_count = new_rows_count

    def _update_description(self, result_set: ydb.convert.ResultSet) -> None:
        if not result_set.columns:
            # We should not rely on 'empty' result sets,
            # because they can appear at any moment
            return

        self._description = [
            (
                col.name,
                _get_column_type(col.type),
                None,
                None,
                None,
                None,
                None,
            )
            for col in result_set.columns
        ]

    def _fill_buffer(self, result_set_list: list) -> None:
        for result_set in result_set_list:
            self._update_result_set(result_set, replace_current=False)

    def _raise_if_running(self) -> None:
        if self._state == CursorStatus.running:
            raise ProgrammingError(
                "Some records have not been fetched. "
                "Fetch the remaining records before executing the next query."
            )

    def _raise_if_closed(self) -> None:
        if self.is_closed:
            raise InterfaceError(
                "Could not perform operation: Cursor is closed."
            )

    @property
    def is_closed(self) -> bool:
        return self._state == CursorStatus.closed

    def _reset_result(self) -> None:
        self._rows = None
        self._rows_count = -1
        self._description = None

    def _begin_query(self) -> None:
        self._reset_result()
        self._state = CursorStatus.running

    def _finish_query(self) -> None:
        self._state = CursorStatus.finished

    def _fetchone_from_buffer(self) -> tuple | None:
        self._raise_if_closed()
        return next(self._rows or iter([]), None)

    def _fetchmany_from_buffer(self, size: int | None = None) -> list:
        self._raise_if_closed()
        return list(
            itertools.islice(self._rows or iter([]), size or self.arraysize)
        )

    def _fetchall_from_buffer(self) -> list:
        self._raise_if_closed()
        return list(self._rows or iter([]))

    def _append_table_path_prefix(self, query: str) -> str:
        if self._table_path_prefix:
            prgm = f'PRAGMA TablePathPrefix = "{self._table_path_prefix}";\n'
            return prgm + query
        return query


class Cursor(BufferedCursor):
    def __init__(
        self,
        connection: Connection,
        session_pool: ydb.QuerySessionPool,
        tx_mode: ydb.BaseQueryTxMode,
        request_settings: ydb.BaseRequestSettings,
        retry_settings: ydb.RetrySettings,
        table_path_prefix: str = "",
        pyformat: bool = False,
    ) -> None:
        super().__init__()
        self._connection = connection
        self._session_pool = session_pool
        self._tx_mode = tx_mode
        self._request_settings = request_settings
        self._retry_settings = retry_settings
        self._table_path_prefix = table_path_prefix
        self._pyformat = pyformat
        self._stream: Iterator | None = None

    @property
    def _tx_context(self) -> ydb.QueryTxContext | None:
        # Read the transaction from the connection on every access: a cursor
        # must not pin the transaction that was open when it was created.
        return self._connection._tx_context

    def fetchone(self) -> tuple | None:
        return self._fetchone_from_buffer()

    def fetchmany(self, size: int | None = None) -> list:
        size = size or self.arraysize
        return self._fetchmany_from_buffer(size)

    def fetchall(self) -> list:
        return self._fetchall_from_buffer()

    def _get_request_settings(self) -> ydb.BaseRequestSettings:
        settings = self._request_settings.make_copy()

        if self._request_settings.trace_id is None:
            settings = settings.with_trace_id(maybe_get_current_trace_id())

        return settings

    def _materialize(
        self, stream: Iterator[ydb.convert.ResultSet]
    ) -> list[ydb.convert.ResultSet]:
        return list(stream)

    @handle_ydb_errors
    @invalidate_cursor_on_ydb_error
    def _execute_generic_query(
        self, query: str, parameters: dict | None = None
    ) -> list[ydb.convert.ResultSet]:
        settings = self._get_request_settings()

        def callee(
            session: ydb.QuerySession,
        ) -> list[ydb.convert.ResultSet]:
            return self._materialize(
                session.execute(
                    query=query,
                    parameters=parameters,
                    settings=settings,
                )
            )

        return self._session_pool.retry_operation_sync(
            callee,
            retry_settings=self._retry_settings,
        )

    @handle_ydb_errors
    @invalidate_cursor_on_ydb_error
    def _execute_query(
        self,
        query: str,
        parameters: dict | None,
        pool_id: str | None,
    ) -> list[ydb.convert.ResultSet]:
        settings = self._get_request_settings()

        def execute_tx(
            tx_context: ydb.QueryTxContext, *, commit_tx: bool
        ) -> list[ydb.convert.ResultSet]:
            if pool_id is None:
                stream = tx_context.execute(
                    query=query,
                    parameters=parameters,
                    commit_tx=commit_tx,
                    settings=settings,
                )
            else:
                stream = tx_context.execute(
                    query=query,
                    parameters=parameters,
                    commit_tx=commit_tx,
                    settings=settings,
                    pool_id=pool_id,
                )
            return self._materialize(stream)

        tx_context = self._tx_context
        if tx_context is not None:
            return execute_tx(tx_context, commit_tx=False)

        def callee(
            session: ydb.QuerySession,
        ) -> list[ydb.convert.ResultSet]:
            return execute_tx(
                session.transaction(self._tx_mode), commit_tx=True
            )

        return self._session_pool.retry_operation_sync(
            callee,
            retry_settings=self._retry_settings,
        )

    def execute_scheme(
        self,
        query: str,
        parameters: ParametersType | None = None,
    ) -> None:
        self._raise_if_closed()

        query = self._append_table_path_prefix(query)
        ydb_parameters = _as_ydb_parameters(parameters)
        self._begin_query()

        result_list = self._execute_generic_query(
            query=query, parameters=ydb_parameters
        )
        self._fill_buffer(result_list)
        self._finish_query()

    def execute(
        self,
        query: str,
        parameters: ParametersType | None = None,
        *,
        pool_id: str | None = None,
    ) -> None:
        self._raise_if_closed()
        self._raise_if_running()
        _validate_pool_id(pool_id)

        query = self._append_table_path_prefix(query)

        if self._pyformat and parameters is not None:
            query, parameters = convert_query_parameters(query, parameters)

        ydb_parameters = _as_ydb_parameters(parameters)
        self._begin_query()

        result_list = self._execute_query(
            query=query, parameters=ydb_parameters, pool_id=pool_id
        )
        self._fill_buffer(result_list)
        self._finish_query()

    def executemany(
        self,
        query: str,
        seq_of_parameters: Sequence[ParametersType],
        *,
        pool_id: str | None = None,
    ) -> None:
        _validate_pool_id(pool_id)
        for parameters in seq_of_parameters:
            if pool_id is None:
                self.execute(query, parameters)
            else:
                self.execute(query, parameters, pool_id=pool_id)

    def nextset(self) -> bool:
        return False

    def close(self) -> None:
        if self._state == CursorStatus.closed:
            return

        self._state = CursorStatus.closed

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: object,
    ) -> None:
        self.close()


class AsyncCursor(BufferedCursor):
    def __init__(
        self,
        connection: AsyncConnection,
        session_pool: ydb.aio.QuerySessionPool,
        tx_mode: ydb.BaseQueryTxMode,
        request_settings: ydb.BaseRequestSettings,
        retry_settings: ydb.RetrySettings,
        table_path_prefix: str = "",
        pyformat: bool = False,
    ) -> None:
        super().__init__()
        self._connection = connection
        self._session_pool = session_pool
        self._tx_mode = tx_mode
        self._request_settings = request_settings
        self._retry_settings = retry_settings
        self._table_path_prefix = table_path_prefix
        self._pyformat = pyformat
        self._stream: AsyncIterator | None = None

    @property
    def _tx_context(self) -> ydb.aio.QueryTxContext | None:
        # Read the transaction from the connection on every access: a cursor
        # must not pin the transaction that was open when it was created.
        return self._connection._tx_context

    def fetchone(self) -> tuple | None:
        return self._fetchone_from_buffer()

    def fetchmany(self, size: int | None = None) -> list:
        size = size or self.arraysize
        return self._fetchmany_from_buffer(size)

    def fetchall(self) -> list:
        return self._fetchall_from_buffer()

    def _get_request_settings(self) -> ydb.BaseRequestSettings:
        settings = self._request_settings.make_copy()

        if self._request_settings.trace_id is None:
            settings = settings.with_trace_id(maybe_get_current_trace_id())

        return settings

    async def _materialize(
        self, stream: AsyncIterator[ydb.convert.ResultSet]
    ) -> list[ydb.convert.ResultSet]:
        return [result_set async for result_set in stream]

    @handle_ydb_errors
    @invalidate_cursor_on_ydb_error
    async def _execute_generic_query(
        self, query: str, parameters: dict | None = None
    ) -> list[ydb.convert.ResultSet]:
        settings = self._get_request_settings()

        async def callee(
            session: ydb.aio.QuerySession,
        ) -> list[ydb.convert.ResultSet]:
            return await self._materialize(
                await session.execute(
                    query=query,
                    parameters=parameters,
                    settings=settings,
                )
            )

        return await self._session_pool.retry_operation_async(
            callee,
            retry_settings=self._retry_settings,
        )

    @handle_ydb_errors
    @invalidate_cursor_on_ydb_error
    async def _execute_query(
        self,
        query: str,
        parameters: dict | None,
        pool_id: str | None,
    ) -> list[ydb.convert.ResultSet]:
        settings = self._get_request_settings()

        async def execute_tx(
            tx_context: ydb.aio.QueryTxContext, *, commit_tx: bool
        ) -> list[ydb.convert.ResultSet]:
            if pool_id is None:
                stream = await tx_context.execute(
                    query=query,
                    parameters=parameters,
                    commit_tx=commit_tx,
                    settings=settings,
                )
            else:
                stream = await tx_context.execute(
                    query=query,
                    parameters=parameters,
                    commit_tx=commit_tx,
                    settings=settings,
                    pool_id=pool_id,
                )
            return await self._materialize(stream)

        tx_context = self._tx_context
        if tx_context is not None:
            return await execute_tx(tx_context, commit_tx=False)

        async def callee(
            session: ydb.aio.QuerySession,
        ) -> list[ydb.convert.ResultSet]:
            return await execute_tx(
                session.transaction(self._tx_mode), commit_tx=True
            )

        return await self._session_pool.retry_operation_async(
            callee,
            retry_settings=self._retry_settings,
        )

    async def execute_scheme(
        self,
        query: str,
        parameters: ParametersType | None = None,
    ) -> None:
        self._raise_if_closed()

        query = self._append_table_path_prefix(query)
        ydb_parameters = _as_ydb_parameters(parameters)
        self._begin_query()

        result_list = await self._execute_generic_query(
            query=query, parameters=ydb_parameters
        )
        self._fill_buffer(result_list)
        self._finish_query()

    async def execute(
        self,
        query: str,
        parameters: ParametersType | None = None,
        *,
        pool_id: str | None = None,
    ) -> None:
        self._raise_if_closed()
        self._raise_if_running()
        _validate_pool_id(pool_id)

        query = self._append_table_path_prefix(query)

        if self._pyformat and parameters is not None:
            query, parameters = convert_query_parameters(query, parameters)

        ydb_parameters = _as_ydb_parameters(parameters)
        self._begin_query()

        result_list = await self._execute_query(
            query=query, parameters=ydb_parameters, pool_id=pool_id
        )
        self._fill_buffer(result_list)
        self._finish_query()

    async def executemany(
        self,
        query: str,
        seq_of_parameters: Sequence[ParametersType],
        *,
        pool_id: str | None = None,
    ) -> None:
        _validate_pool_id(pool_id)
        for parameters in seq_of_parameters:
            if pool_id is None:
                await self.execute(query, parameters)
            else:
                await self.execute(query, parameters, pool_id=pool_id)

    async def nextset(self) -> bool:
        return False

    def close(self) -> None:
        if self._state == CursorStatus.closed:
            return

        self._state = CursorStatus.closed

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: object,
    ) -> None:
        self.close()
