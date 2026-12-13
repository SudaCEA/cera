"""Immutable data contracts, exceptions and strict config parsing for ``dsh_acp``.

This module is intentionally free of runtime/transport state so it can be
imported directly (by tests or tooling) without activating a ``cera`` load
context or requiring the optional ACP transport extras.
"""

from __future__ import annotations

import math
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal
from urllib.parse import SplitResult, urlsplit, urlunsplit

from cera.connection import validate_endpoint_url

__all__ = [
    "DSH_ACP_CONFIG_KEYS",
    "DSH_HTTP_SCHEMES",
    "DSH_WS_SCHEMES",
    "DshAcpConfig",
    "DshAcpError",
    "DshNotConnectedError",
    "DshTransportError",
    "DshRpcError",
    "DshTimeoutError",
    "DshStatus",
    "DshDisconnectInfo",
    "DshSessionInfo",
    "DshSessionListResult",
    "DshToolCallSummary",
    "DshPromptResult",
    "DshUpdateEvent",
    "DshPermissionOption",
    "DshPermissionRequestContext",
    "DshPermissionAudit",
    "DshStreamEvent",
    "parse_dsh_acp_config",
    "redact_url",
]

#: URL schemes routed through the Streamable HTTP transport.
DSH_HTTP_SCHEMES: frozenset[str] = frozenset({"http", "https"})
#: URL schemes routed through the WebSocket transport.
DSH_WS_SCHEMES: frozenset[str] = frozenset({"ws", "wss"})

#: The complete set of accepted ``modules.dsh_acp`` keys.
DSH_ACP_CONFIG_KEYS: frozenset[str] = frozenset(
    {
        "url",
        "token",
        "headers",
        "http2",
        "verify_tls",
        "connect_timeout",
        "write_timeout",
        "on_missing_url",
        "connect_on_startup",
        "on_connect_error",
        "auto_reconnect",
        "reconnect_delay",
        "reconnect_max_delay",
        "init_timeout",
        "prompt_timeout",
        "shutdown_timeout",
        "default_cwd",
        "default_model",
        "default_reasoning_effort",
        "permission_policy",
        "permission_provider",
        "permission_timeout",
        "permission_fallback",
        "publish_updates",
        "console_commands",
    }
)

_ON_MISSING_URL_VALUES = frozenset({"skip", "error"})
_ON_CONNECT_ERROR_VALUES = frozenset({"warn", "error"})
_REASONING_EFFORT_VALUES = frozenset({"", "off", "low", "high", "max"})
_PERMISSION_POLICY_VALUES = frozenset(
    {"reject", "allow_once", "allow_always", "cancel", "delegate"}
)
_PERMISSION_FALLBACK_VALUES = frozenset(
    {"reject", "cancel", "allow_once", "allow_always"}
)


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class DshAcpError(RuntimeError):
    """Base class for every ``dsh_acp`` runtime failure."""


class DshNotConnectedError(DshAcpError):
    """The adapter is not connected (missing URL, skipped or disconnected)."""


class DshTransportError(DshAcpError):
    """HTTP status, ``httpx2`` or WebSocket level transport failure."""


class DshRpcError(DshAcpError):
    """A remote JSON-RPC error returned by the ``dsh`` agent."""

    def __init__(
        self,
        message: str,
        *,
        code: int,
        rpc_message: str | None = None,
        data: Any = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.rpc_message = message if rpc_message is None else rpc_message
        self.data = data

    @classmethod
    def from_request_error(cls, error: Any) -> DshRpcError:
        """Wrap an ``acp.RequestError`` preserving its JSON-RPC fields."""

        code = getattr(error, "code", -32603)
        rpc_message = getattr(error, "message", None) or str(error)
        data = getattr(error, "data", None)
        return cls(
            f"dsh rpc error {code}: {rpc_message}",
            code=int(code) if isinstance(code, int) else -32603,
            rpc_message=str(rpc_message),
            data=data,
        )


class DshTimeoutError(DshAcpError, TimeoutError):
    """A connection, ``initialize`` handshake or prompt timeout."""


# ---------------------------------------------------------------------------
# Core immutable payloads
# ---------------------------------------------------------------------------


@dataclass(slots=True, frozen=True)
class DshStatus:
    state: Literal["connected", "disconnected", "skipped"]
    url: str = ""
    transport: Literal["http", "ws", ""] = ""
    protocol_version: int | None = None
    agent_name: str | None = None
    agent_version: str | None = None
    capabilities: dict[str, Any] = field(default_factory=dict)
    tracked_sessions: tuple[str, ...] = ()
    error: str | None = None


@dataclass(slots=True, frozen=True)
class DshDisconnectInfo:
    url: str
    transport: Literal["http", "ws", ""]
    reason: str
    expected: bool


@dataclass(slots=True, frozen=True)
class DshSessionInfo:
    session_id: str
    cwd: str
    config_options: tuple[dict[str, Any], ...] = ()


@dataclass(slots=True, frozen=True)
class DshSessionListResult:
    sessions: tuple[dict[str, Any], ...]
    next_cursor: str | None = None


@dataclass(slots=True, frozen=True)
class DshToolCallSummary:
    tool_call_id: str
    title: str | None = None
    kind: str | None = None
    status: str | None = None


@dataclass(slots=True, frozen=True)
class DshPromptResult:
    session_id: str
    text: str
    thoughts: str
    stop_reason: str
    tool_calls: tuple[DshToolCallSummary, ...] = ()
    usage: dict[str, Any] | None = None


@dataclass(slots=True, frozen=True)
class DshUpdateEvent:
    session_id: str
    kind: Literal[
        "message",
        "thought",
        "tool",
        "plan",
        "usage",
        "mode",
        "config",
        "info",
        "notice",
        "other",
    ]
    text: str = ""
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True, frozen=True)
class DshPermissionOption:
    option_id: str
    name: str
    kind: str  # "allow_once" | "allow_always" | "reject_once" | "reject_always"


@dataclass(slots=True, frozen=True)
class DshPermissionRequestContext:
    session_id: str
    tool_call_id: str
    title: str | None
    kind: str | None  # ToolKind: "read" | "edit" | "delete" | "execute" | ...
    raw_input: Any = None
    options: tuple[DshPermissionOption, ...] = ()


@dataclass(slots=True, frozen=True)
class DshPermissionAudit:
    session_id: str
    tool_call_id: str
    title: str | None
    policy: str
    outcome: Literal["selected", "cancelled"]
    option_id: str | None = None


@dataclass(slots=True, frozen=True)
class DshStreamEvent:
    kind: Literal["session_ready", "update", "turn_done", "error"]
    session_id: str = ""
    data: Any = None
    error: str | None = None


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


def _parse_url(value: Any) -> tuple[str, SplitResult]:
    if not isinstance(value, str):
        raise ValueError(f"dsh_acp.url must be a string, got {value!r}")
    text = value.strip()
    if not text:
        return "", SplitResult("", "", "", "", "")
    if any(char.isspace() for char in text):
        raise ValueError(f"dsh_acp.url must not contain whitespace, got {value!r}")
    try:
        parts = urlsplit(text)
    except ValueError as exc:
        raise ValueError(f"invalid dsh_acp.url {value!r}: {exc}") from exc
    scheme = parts.scheme.lower()
    if scheme not in DSH_HTTP_SCHEMES and scheme not in DSH_WS_SCHEMES:
        raise ValueError(
            f"dsh_acp.url {value!r} must use one of http://, https://, ws:// "
            "or wss://"
        )
    if not parts.netloc.strip():
        raise ValueError(f"dsh_acp.url {value!r} is missing a network host")
    try:
        hostname = parts.hostname
    except ValueError as exc:
        raise ValueError(f"invalid dsh_acp.url {value!r}: {exc}") from exc
    if not hostname:
        raise ValueError(f"dsh_acp.url {value!r} is missing a network host")
    return text, parts


_URL_USERINFO_RE = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*://)([^/@\s]+)@")


def redact_url(url: str) -> str:
    """Return ``url`` without userinfo credentials (for logs/status payloads)."""

    if not isinstance(url, str) or not url:
        return ""
    try:
        parts = urlsplit(url)
    except ValueError:
        return ""
    if "@" not in parts.netloc:
        return url
    host = parts.netloc.rsplit("@", 1)[1]
    return urlunsplit(
        (parts.scheme, host, parts.path, parts.query, parts.fragment)
    )


def redact_text_urls(text: str) -> str:
    """Strip any embedded ``scheme://userinfo@`` credentials inside ``text``."""

    if not text or "@" not in text:
        return text
    return _URL_USERINFO_RE.sub(r"\1", text)


def _strict_bool(value: Any, *, label: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{label} must be a boolean, got {value!r}")
    return value


def _positive_float(value: Any, *, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{label} must be a positive number, got {value!r}")
    try:
        number = float(value)
    except OverflowError:
        raise ValueError(f"{label} is out of range: {value!r}") from None
    if not math.isfinite(number) or number <= 0:
        raise ValueError(
            f"{label} must be a positive finite number, got {value!r}"
        )
    return number


def _optional_positive_float(value: Any, *, label: str) -> float | None:
    if value is None:
        return None
    return _positive_float(value, label=label)


def _enum(value: Any, *, label: str, allowed: frozenset[str]) -> str:
    if not isinstance(value, str) or value not in allowed:
        choices = ", ".join(repr(item) for item in sorted(allowed))
        raise ValueError(f"{label} must be one of {choices}, got {value!r}")
    return value


def _string(value: Any, *, label: str, allow_empty: bool = True) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{label} must be a string, got {value!r}")
    text = value.strip()
    if not allow_empty and not text:
        raise ValueError(f"{label} must be a non-empty string")
    return text


def _parse_headers(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise ValueError(
            "dsh_acp.headers must be a mapping of string header names to "
            f"string values, got {type(value).__name__}"
        )
    headers: dict[str, str] = {}
    for key, item in value.items():
        if not isinstance(key, str) or not key:
            raise ValueError(
                f"dsh_acp.headers keys must be non-empty strings, got {key!r}"
            )
        if not isinstance(item, str):
            raise ValueError(
                f"dsh_acp.headers value for {key!r} must be a string, "
                f"got {item!r}"
            )
        headers[key] = item
    return headers


def _has_authorization(headers: Mapping[str, str]) -> bool:
    return any(key.lower() == "authorization" for key in headers)


@dataclass(slots=True, frozen=True)
class DshAcpConfig:
    """Fully validated ``modules.dsh_acp`` configuration."""

    url: str = ""
    token: str = field(default="", repr=False)
    headers: dict[str, str] = field(default_factory=dict, repr=False)
    http2: bool = True
    verify_tls: bool | str = True
    connect_timeout: float = 10.0
    write_timeout: float = 30.0
    on_missing_url: Literal["skip", "error"] = "skip"
    connect_on_startup: bool = True
    on_connect_error: Literal["warn", "error"] = "warn"
    auto_reconnect: bool = True
    reconnect_delay: float = 3.0
    reconnect_max_delay: float = 60.0
    init_timeout: float = 20.0
    prompt_timeout: float | None = 300.0
    shutdown_timeout: float = 5.0
    default_cwd: str = "."
    default_model: str = ""
    default_reasoning_effort: str = ""
    permission_policy: Literal[
        "reject", "allow_once", "allow_always", "cancel", "delegate"
    ] = "reject"
    permission_provider: str = ""
    permission_timeout: float = 60.0
    permission_fallback: Literal[
        "reject", "cancel", "allow_once", "allow_always"
    ] = "reject"
    publish_updates: bool = True
    console_commands: bool = False

    def __repr__(self) -> str:
        return (
            f"DshAcpConfig(url={self.display_url!r}, "
            f"transport={self.transport!r}, "
            f"http2={self.http2!r}, "
            f"verify_tls={self.verify_tls!r}, "
            f"on_missing_url={self.on_missing_url!r}, "
            f"connect_on_startup={self.connect_on_startup!r}, "
            f"on_connect_error={self.on_connect_error!r}, "
            f"auto_reconnect={self.auto_reconnect!r}, "
            f"permission_policy={self.permission_policy!r}, "
            f"publish_updates={self.publish_updates!r}, "
            f"console_commands={self.console_commands!r})"
        )

    @property
    def scheme(self) -> str:
        """Lower-case URL scheme, or ``""`` when no URL is configured."""

        if not self.url:
            return ""
        return urlsplit(self.url).scheme.lower()

    @property
    def transport(self) -> Literal["http", "ws", ""]:
        """Transport family selected from the configured URL scheme."""

        scheme = self.scheme
        if scheme in DSH_HTTP_SCHEMES:
            return "http"
        if scheme in DSH_WS_SCHEMES:
            return "ws"
        return ""

    @property
    def has_url(self) -> bool:
        return bool(self.url)

    @property
    def display_url(self) -> str:
        """Credential-free URL suitable for logs and :class:`DshStatus`."""

        return redact_url(self.url)

    @property
    def has_bearer_token(self) -> bool:
        """Whether a Bearer token should be injected into outgoing headers."""

        return bool(self.token) and not _has_authorization(self.headers)

    def merged_headers(self) -> dict[str, str]:
        """Return request headers with the configured Bearer token injected."""

        headers = dict(self.headers)
        if self.has_bearer_token:
            headers["Authorization"] = f"Bearer {self.token}"
        return headers


def parse_dsh_acp_config(raw: Mapping[str, Any] | None) -> DshAcpConfig:
    """Validate ``modules.dsh_acp`` fail-fast and resolve defaults.

    Every unknown key, malformed value, out-of-range number and inconsistent
    ``"delegate"`` permission policy raises :class:`ValueError` immediately.
    Empty ``url`` / ``token`` fall back to ``CEA_DSH_ACP_URL`` /
    ``CEA_DSH_ACP_TOKEN``.
    """

    if raw is None:
        raw = {}
    if not isinstance(raw, Mapping):
        raise ValueError(
            f"modules.dsh_acp must be a mapping, got {type(raw).__name__}"
        )
    cfg = dict(raw)

    unknown = sorted(set(cfg) - DSH_ACP_CONFIG_KEYS)
    if unknown:
        raise ValueError(
            "modules.dsh_acp has unknown key(s): "
            + ", ".join(repr(key) for key in unknown)
        )

    raw_url = _string(cfg.get("url", ""), label="dsh_acp.url")
    if not raw_url:
        raw_url = os.environ.get("CEA_DSH_ACP_URL", "").strip()
    url, _parts = _parse_url(raw_url)

    raw_token = cfg.get("token", "")
    if not isinstance(raw_token, str):
        raise ValueError(
            f"dsh_acp.token must be a string, got {raw_token!r}"
        )
    token = raw_token.strip()
    if not token:
        token = os.environ.get("CEA_DSH_ACP_TOKEN", "").strip()

    headers = _parse_headers(cfg.get("headers", {}))

    raw_http2 = cfg.get("http2", True)
    http2 = _strict_bool(raw_http2, label="dsh_acp.http2")

    verify_tls: bool | str = cfg.get("verify_tls", True)
    if isinstance(verify_tls, bool):
        pass
    elif isinstance(verify_tls, str):
        verify_tls = verify_tls.strip()
        if not verify_tls:
            raise ValueError(
                "dsh_acp.verify_tls must be a boolean or a non-empty CA path"
            )
    else:
        raise ValueError(
            "dsh_acp.verify_tls must be a boolean or a CA certificate path, "
            f"got {verify_tls!r}"
        )

    connect_timeout = _positive_float(
        cfg.get("connect_timeout", 10.0), label="dsh_acp.connect_timeout"
    )
    write_timeout = _positive_float(
        cfg.get("write_timeout", 30.0), label="dsh_acp.write_timeout"
    )
    on_missing_url = _enum(
        cfg.get("on_missing_url", "skip"),
        label="dsh_acp.on_missing_url",
        allowed=_ON_MISSING_URL_VALUES,
    )
    connect_on_startup = _strict_bool(
        cfg.get("connect_on_startup", True), label="dsh_acp.connect_on_startup"
    )
    on_connect_error = _enum(
        cfg.get("on_connect_error", "warn"),
        label="dsh_acp.on_connect_error",
        allowed=_ON_CONNECT_ERROR_VALUES,
    )
    auto_reconnect = _strict_bool(
        cfg.get("auto_reconnect", True), label="dsh_acp.auto_reconnect"
    )
    reconnect_delay = _positive_float(
        cfg.get("reconnect_delay", 3.0), label="dsh_acp.reconnect_delay"
    )
    reconnect_max_delay = _positive_float(
        cfg.get("reconnect_max_delay", 60.0),
        label="dsh_acp.reconnect_max_delay",
    )
    if reconnect_max_delay < reconnect_delay:
        raise ValueError(
            "dsh_acp.reconnect_max_delay must be greater than or equal to "
            "dsh_acp.reconnect_delay"
        )

    init_timeout = _positive_float(
        cfg.get("init_timeout", 20.0), label="dsh_acp.init_timeout"
    )
    prompt_timeout = _optional_positive_float(
        cfg.get("prompt_timeout", 300.0), label="dsh_acp.prompt_timeout"
    )
    shutdown_timeout = _positive_float(
        cfg.get("shutdown_timeout", 5.0), label="dsh_acp.shutdown_timeout"
    )
    default_cwd = _string(
        cfg.get("default_cwd", "."),
        label="dsh_acp.default_cwd",
        allow_empty=False,
    )
    default_model = _string(
        cfg.get("default_model", ""), label="dsh_acp.default_model"
    )
    default_reasoning_effort = _enum(
        cfg.get("default_reasoning_effort", ""),
        label="dsh_acp.default_reasoning_effort",
        allowed=_REASONING_EFFORT_VALUES,
    )
    permission_policy = _enum(
        cfg.get("permission_policy", "reject"),
        label="dsh_acp.permission_policy",
        allowed=_PERMISSION_POLICY_VALUES,
    )
    permission_provider = _string(
        cfg.get("permission_provider", ""),
        label="dsh_acp.permission_provider",
    )
    permission_timeout = _positive_float(
        cfg.get("permission_timeout", 60.0),
        label="dsh_acp.permission_timeout",
    )
    permission_fallback = _enum(
        cfg.get("permission_fallback", "reject"),
        label="dsh_acp.permission_fallback",
        allowed=_PERMISSION_FALLBACK_VALUES,
    )
    publish_updates = _strict_bool(
        cfg.get("publish_updates", True), label="dsh_acp.publish_updates"
    )
    console_commands = _strict_bool(
        cfg.get("console_commands", False), label="dsh_acp.console_commands"
    )

    if permission_policy == "delegate":
        if not permission_provider:
            raise ValueError(
                "dsh_acp.permission_provider is required when "
                "permission_policy is 'delegate'"
            )
        # Reuse the framework's literal endpoint URL rules (no whitespace,
        # wildcards, or empty values).
        validate_endpoint_url(permission_provider)

    if not url and on_missing_url == "error":
        raise ValueError(
            "dsh_acp.url is required (modules.dsh_acp.url or the "
            "CEA_DSH_ACP_URL environment variable) when on_missing_url is "
            "'error'"
        )

    return DshAcpConfig(
        url=url,
        token=token,
        headers=headers,
        http2=http2,
        verify_tls=verify_tls,
        connect_timeout=connect_timeout,
        write_timeout=write_timeout,
        on_missing_url=on_missing_url,  # type: ignore[arg-type]
        connect_on_startup=connect_on_startup,
        on_connect_error=on_connect_error,  # type: ignore[arg-type]
        auto_reconnect=auto_reconnect,
        reconnect_delay=reconnect_delay,
        reconnect_max_delay=reconnect_max_delay,
        init_timeout=init_timeout,
        prompt_timeout=prompt_timeout,
        shutdown_timeout=shutdown_timeout,
        default_cwd=default_cwd,
        default_model=default_model,
        default_reasoning_effort=default_reasoning_effort,
        permission_policy=permission_policy,  # type: ignore[arg-type]
        permission_provider=permission_provider,
        permission_timeout=permission_timeout,
        permission_fallback=permission_fallback,  # type: ignore[arg-type]
        publish_updates=publish_updates,
        console_commands=console_commands,
    )
