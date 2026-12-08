from __future__ import annotations

from typing import TYPE_CHECKING, TypedDict

if TYPE_CHECKING:
    from asyncio import AbstractEventLoop
    from collections.abc import Awaitable, Callable
    from os import PathLike

    from asyncpg import Record, connect_utils, connection
    from asyncpg.pool import (
        _Connect,  # pyright: ignore[reportPrivateUsage]
        _InitCallback,  # pyright: ignore[reportPrivateUsage]
        _SetupCallback,  # pyright: ignore[reportPrivateUsage]
    )

    StrPath = str | PathLike[str]


class PoolOptions(TypedDict, total=False):
    """Native asyncpg pool and connection options."""

    init_size: int | None
    min_size: int
    max_size: int
    max_queries: int
    max_inactive_connection_lifetime: float
    setup: _SetupCallback[Record] | None
    init: _InitCallback[Record] | None
    loop: AbstractEventLoop | None
    connect: _Connect[Record] | None
    reset: Callable[[connection.Connection[Record]], Awaitable[None]] | None
    connection_class: type[connection.Connection[Record]]
    record_class: type[Record]
    host: connection._HostType | None  # pyright: ignore[reportPrivateUsage]
    port: connection._PortType | None  # pyright: ignore[reportPrivateUsage]
    user: str | None
    password: connect_utils._PasswordType | None  # pyright: ignore[reportPrivateUsage]
    passfile: str | None
    service: str | None
    servicefile: StrPath | None
    database: str | None
    timeout: float
    statement_cache_size: int
    max_cached_statement_lifetime: int
    max_cacheable_statement_size: int
    command_timeout: float | None
    ssl: connection._SSLType | None  # pyright: ignore[reportPrivateUsage]
    direct_tls: bool | None
    target_session_attrs: connect_utils.SessionAttribute | None
    krbsrvname: str | None
    gsslib: connection._GSSLibType | None  # pyright: ignore[reportPrivateUsage]
    server_settings: dict[str, str] | None
