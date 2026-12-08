from __future__ import annotations

import ssl
from typing import TYPE_CHECKING, TypedDict

if TYPE_CHECKING:
    from nats.aio.client import (
        Callback,
        CredentialCallback,
        Credentials,
        ErrorCallback,
        JWTCallback,
        ReconnectToServerHandler,
        SignatureCallback,
        TokenCallback,
    )


class ConnectOptions(TypedDict, total=False):
    """Native NATS client connection options."""

    error_cb: ErrorCallback | None
    disconnected_cb: Callback | None
    closed_cb: Callback | None
    discovered_server_cb: Callback | None
    reconnected_cb: Callback | None
    name: str | None
    pedantic: bool
    verbose: bool
    allow_reconnect: bool
    connect_timeout: int
    reconnect_time_wait: int
    max_reconnect_attempts: int
    ping_interval: int
    max_outstanding_pings: int
    dont_randomize: bool
    flusher_queue_size: int
    no_echo: bool
    tls: ssl.SSLContext | None
    tls_hostname: str | None
    tls_handshake_first: bool
    user: str | CredentialCallback | None
    password: str | CredentialCallback | None
    token: str | TokenCallback | None
    drain_timeout: int
    signature_cb: SignatureCallback | None
    user_jwt_cb: JWTCallback | None
    user_credentials: Credentials | None
    nkeys_seed: str | None
    nkeys_seed_str: str | None
    inbox_prefix: str | bytes
    pending_size: int
    flush_timeout: float | None
    ws_connection_headers: dict[str, list[str]] | None
    reconnect_to_server_handler: ReconnectToServerHandler | None
    lame_duck_mode_cb: Callback | None
    skip_subject_validation: bool
