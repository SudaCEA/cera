"""Offline unit tests for the ``cea/module/dsh_acp`` remote ACP client module.

The transport tests bridge the real ACP Streamable HTTP server
(:class:`acp.http.server.AcpServer`) to an in-memory ``httpx2.MockTransport``
SSE stream, so the full POST + SSE + DELETE flow runs without any network.
WebSocket tests use an injected in-memory transport pair.
"""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
from dataclasses import FrozenInstanceError
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx2
import pytest
import yaml
from acp import PROTOCOL_VERSION
from acp._transport import memory_transport_pair
from acp.agent.connection import AgentSideConnection
from acp.http.protocol import CONNECTION_ID_HEADER, SESSION_ID_HEADER
from acp.http.server import AcpServer
from acp.schema import (
    AgentMessageChunk,
    AgentThoughtChunk,
    ConfigOptionUpdate,
    CurrentModeUpdate,
    Implementation,
    InitializeResponse,
    ListSessionsResponse,
    NewSessionResponse,
    PermissionOption,
    PromptResponse,
    RequestPermissionResponse,
    ResumeSessionResponse,
    SessionInfo,
    SessionInfoUpdate,
    SessionUpdateNotice,
    SetSessionConfigOptionResponse,
    TextContentBlock,
    ToolCallProgress,
    ToolCallStart,
    ToolCallUpdate,
    UsageUpdate,
    UserMessageChunk,
)

import cera
from cera.connection import EndpointNotFoundError, create_connection_pair
from cera.engine import Engine
from cera.loader import load_profile_config, load_profile_modules
from cera.types import Bus, InEvent, SysEvent
from cea.module.dsh_acp import adapter as adapter_module
from cea.module.dsh_acp.adapter import DshAcpAdapter, _ObservableTransport
from cea.module.dsh_acp.client import (
    DshAcpClient,
    TurnAggregator,
    normalize_update,
)
from cea.module.dsh_acp.commands import COMMAND_HELP, on_console_dsh_command
from cea.module.dsh_acp.types import (
    DshAcpConfig,
    DshAcpError,
    DshDisconnectInfo,
    DshNotConnectedError,
    DshPermissionAudit,
    DshPermissionOption,
    DshPermissionRequestContext,
    DshPromptResult,
    DshRpcError,
    DshSessionInfo,
    DshSessionListResult,
    DshStatus,
    DshStreamEvent,
    DshTimeoutError,
    DshToolCallSummary,
    DshTransportError,
    DshUpdateEvent,
    parse_dsh_acp_config,
    redact_url,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DSH_MODULE_SRC = REPO_ROOT / "cea" / "module" / "dsh_acp"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def install_dsh_module(profile: Path) -> None:
    target = profile / "module" / "dsh_acp"
    shutil.copytree(
        DSH_MODULE_SRC, target, ignore=shutil.ignore_patterns("__pycache__")
    )


def write_modules(profile: Path, modules: dict[str, object]) -> None:
    (profile / "cera.yaml").write_text(
        yaml.safe_dump({"modules": modules}, sort_keys=False),
        encoding="utf-8",
    )


async def wait_until(predicate, timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition was not met before the timeout")


def log_messages(caplog) -> list[str]:
    return [record.getMessage() for record in caplog.records]


def permission_options() -> list[PermissionOption]:
    return [
        PermissionOption(option_id="a1", name="Allow once", kind="allow_once"),
        PermissionOption(
            option_id="a2", name="Allow always", kind="allow_always"
        ),
        PermissionOption(
            option_id="r1", name="Reject once", kind="reject_once"
        ),
        PermissionOption(
            option_id="r2", name="Reject always", kind="reject_always"
        ),
    ]


class FakeEngine:
    """Minimal Engine double for adapter/client unit tests."""

    def __init__(self, name: str = "test.dsh_acp") -> None:
        self.sys_events: list[SysEvent] = []
        self.in_events: list[InEvent] = []
        self.providers: dict[str, Any] = {}
        self.config_data: dict[str, Any] = {}
        self._logger = logging.getLogger(name)

    def get_logger(self, name: str) -> logging.Logger:
        return self._logger

    def module_config(self, module: str) -> dict[str, Any]:
        return self.config_data

    async def push_sys(self, ev: SysEvent) -> None:
        self.sys_events.append(ev)

    async def push_in(self, ev: InEvent) -> None:
        self.in_events.append(ev)

    async def require(self, url: str, /, *args: Any, **kwargs: Any) -> Any:
        handler = self.providers.get(url)
        if handler is None:
            raise EndpointNotFoundError(f"unregistered provider url: {url!r}")
        return await handler(self, *args, **kwargs)


# -- loopback agent ---------------------------------------------------------


class LoopbackAgent:
    """A scriptable ``acp.Agent`` used on the server side of the loopback."""

    def __init__(self) -> None:
        self.conn: Any = None
        self.new_sessions: list[str] = []
        self.closed: list[str] = []
        self.cancelled: list[str] = []
        self.set_configs: list[tuple[str, str, Any]] = []
        self.prompts: list[tuple[str, str]] = []
        self._session_seq = 0

        self.hold: asyncio.Event | None = None
        self.cancelled_event = asyncio.Event()
        self.barrier: asyncio.Barrier | None = None
        self.prompt_delay = 0.0
        self.ask_permission = False
        self.permission_response: RequestPermissionResponse | None = None

        self._active: dict[str, int] = {}
        self.max_active: dict[str, int] = {}
        self.active_total = 0
        self.max_active_total = 0
        self.closed_connections = 0

    def on_connect(self, conn: Any) -> None:
        self.conn = conn

    async def initialize(
        self, protocol_version: int = 1, **kwargs: Any
    ) -> InitializeResponse:
        return InitializeResponse(
            protocol_version=PROTOCOL_VERSION,
            agent_info=Implementation(name="fake-dsh", version="9.9.9"),
        )

    async def new_session(
        self, cwd: str = ".", mcp_servers: Any = None, **kwargs: Any
    ) -> NewSessionResponse:
        self._session_seq += 1
        session_id = f"s{self._session_seq}"
        self.new_sessions.append(session_id)
        return NewSessionResponse(session_id=session_id)

    async def list_sessions(
        self, cwd: str | None = None, cursor: str | None = None, **kwargs: Any
    ) -> ListSessionsResponse:
        return ListSessionsResponse(
            sessions=[SessionInfo(session_id="saved-1", cwd="/tmp", title="old")],
            next_cursor="cursor-2",
        )

    async def resume_session(
        self, session_id: str, cwd: str = ".", **kwargs: Any
    ) -> ResumeSessionResponse:
        return ResumeSessionResponse()

    async def close_session(self, session_id: str, **kwargs: Any) -> None:
        self.closed.append(session_id)

    async def cancel(self, session_id: str, **kwargs: Any) -> None:
        self.cancelled.append(session_id)
        self.cancelled_event.set()
        if self.hold is not None:
            self.hold.set()

    async def set_config_option(
        self, config_id: str, session_id: str, value: Any, **kwargs: Any
    ) -> SetSessionConfigOptionResponse:
        self.set_configs.append((config_id, session_id, value))
        return SetSessionConfigOptionResponse(config_options=[])

    async def prompt(
        self, session_id: str, prompt: Any, **kwargs: Any
    ) -> PromptResponse:
        text = "".join(
            getattr(block, "text", "") for block in (prompt or ())
        )
        self.prompts.append((session_id, text))

        active = self._active.get(session_id, 0) + 1
        self._active[session_id] = active
        self.max_active[session_id] = max(
            self.max_active.get(session_id, 0), active
        )
        self.active_total += 1
        self.max_active_total = max(self.max_active_total, self.active_total)
        try:
            if self.prompt_delay:
                await asyncio.sleep(self.prompt_delay)
            if self.barrier is not None:
                await self.barrier.wait()
            if self.ask_permission:
                self.permission_response = await self.conn.request_permission(
                    session_id=session_id,
                    tool_call=ToolCallUpdate(
                        tool_call_id="tc1",
                        title="run command",
                        kind="execute",
                        raw_input={"command": "ls"},
                    ),
                    options=permission_options(),
                )
            await self.conn.session_update(
                session_id=session_id,
                update=AgentMessageChunk(
                    content=TextContentBlock(text="hello ")
                ),
            )
            await self.conn.session_update(
                session_id=session_id,
                update=AgentThoughtChunk(
                    content=TextContentBlock(text="thinking ")
                ),
            )
            await self.conn.session_update(
                session_id=session_id,
                update=ToolCallStart(
                    tool_call_id="tool-1",
                    title="run",
                    kind="execute",
                    status="pending",
                ),
            )
            await self.conn.session_update(
                session_id=session_id,
                update=ToolCallProgress(
                    tool_call_id="tool-1", status="completed"
                ),
            )
            await self.conn.session_update(
                session_id=session_id,
                update=UsageUpdate(used=12, size=100),
            )
            if self.hold is not None:
                await self.hold.wait()
        finally:
            self._active[session_id] -= 1
            self.active_total -= 1

        stop_reason = "cancelled" if self.cancelled_event.is_set() else "end_turn"
        return PromptResponse(stop_reason=stop_reason)


# -- HTTP in-memory bridge --------------------------------------------------


class _MockSSEStream(httpx2.AsyncByteStream):
    def __init__(self, agen: Any) -> None:
        self._agen = agen

    async def __aiter__(self):
        async for chunk in self._agen:
            yield chunk

    async def aclose(self) -> None:
        await self._agen.aclose()


class HttpBridge:
    """Patch ``create_http_stream`` to drive a real ``AcpServer`` in memory."""

    def __init__(self, monkeypatch, factory) -> None:
        self._monkeypatch = monkeypatch
        self.factory = factory
        self.server = AcpServer(factory)
        self.mock_clients: list[httpx2.AsyncClient] = []
        self.agents: list[LoopbackAgent] = []
        self.urls: list[str] = []
        self.headers: list[dict[str, str] | None] = []
        self.adapter_clients: list[Any] = []

    async def __aenter__(self) -> "HttpBridge":
        handler = self._handler()
        real_create = adapter_module.create_http_stream
        bridge = self

        def fake_create(url, *, client=None, headers=None):
            bridge.urls.append(url)
            bridge.headers.append(headers)
            bridge.adapter_clients.append(client)
            mock_client = httpx2.AsyncClient(
                transport=httpx2.MockTransport(handler)
            )
            bridge.mock_clients.append(mock_client)
            return real_create(url, client=mock_client, headers=headers)

        self._monkeypatch.setattr(
            adapter_module, "create_http_stream", fake_create
        )
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        for client in self.mock_clients:
            try:
                await client.aclose()
            except Exception:
                pass
        await self.server.close()

    def _handler(self):
        bridge = self

        async def handler(request: httpx2.Request):
            if request.method == "POST":
                message = json.loads(request.content)
                response = await bridge.server.handle_post(
                    message,
                    content_type=request.headers.get("content-type"),
                    connection_id=request.headers.get(CONNECTION_ID_HEADER),
                    session_id=request.headers.get(SESSION_ID_HEADER),
                )
                body = getattr(response, "body", b"")
                return httpx2.Response(
                    response.status_code,
                    headers=dict(response.headers),
                    content=body,
                )
            if request.method == "GET":
                error = bridge.server.validate_stream(
                    connection_id=request.headers.get(CONNECTION_ID_HEADER),
                    session_id=request.headers.get(SESSION_ID_HEADER),
                )
                if error is not None:
                    return httpx2.Response(
                        error.status_code,
                        headers=dict(error.headers),
                        content=getattr(error, "body", b""),
                    )
                agen = bridge.server.open_stream(
                    connection_id=request.headers.get(CONNECTION_ID_HEADER),
                    session_id=request.headers.get(SESSION_ID_HEADER),
                )
                return httpx2.Response(
                    200,
                    headers={"content-type": "text/event-stream"},
                    stream=_MockSSEStream(agen),
                )
            if request.method == "DELETE":
                response = await bridge.server.handle_delete(
                    connection_id=request.headers.get(CONNECTION_ID_HEADER)
                )
                return httpx2.Response(
                    response.status_code,
                    headers=dict(response.headers),
                    content=getattr(response, "body", b""),
                )
            return httpx2.Response(405)

        return handler


def agent_factory(holder: list[LoopbackAgent]):
    def factory(conn: Any) -> LoopbackAgent:
        agent = LoopbackAgent()
        holder.append(agent)
        return agent

    return factory


async def start_adapter(
    engine: FakeEngine,
    *,
    url: str = "http://dsh.test/acp",
    **overrides: Any,
) -> DshAcpAdapter:
    config = parse_dsh_acp_config(
        {"url": url, "connect_on_startup": True, **overrides}
    )
    adapter = DshAcpAdapter(engine, config)
    await adapter.startup()
    return adapter


# ---------------------------------------------------------------------------
# Config parsing and models
# ---------------------------------------------------------------------------


def test_config_defaults() -> None:
    config = parse_dsh_acp_config(None)
    assert config.url == ""
    assert config.transport == ""
    assert config.http2 is True
    assert config.verify_tls is True
    assert config.connect_timeout == 10.0
    assert config.write_timeout == 30.0
    assert config.on_missing_url == "skip"
    assert config.connect_on_startup is True
    assert config.on_connect_error == "warn"
    assert config.auto_reconnect is True
    assert config.prompt_timeout == 300.0
    assert config.permission_policy == "reject"
    assert config.permission_fallback == "reject"
    assert config.publish_updates is True
    assert config.console_commands is False


@pytest.mark.parametrize(
    ("url", "transport", "scheme"),
    [
        ("http://host/acp", "http", "http"),
        ("https://host/acp", "http", "https"),
        ("ws://host/acp", "ws", "ws"),
        ("wss://host/acp", "ws", "wss"),
    ],
)
def test_config_scheme_transport(url: str, transport: str, scheme: str) -> None:
    config = parse_dsh_acp_config({"url": url})
    assert config.transport == transport
    assert config.scheme == scheme


@pytest.mark.parametrize(
    "url",
    [
        "ftp://host/acp",
        "host/acp",
        "http:///acp",
        "http://",
        "http://user@/acp",
        "https:// /acp",
        "http://host /acp",
    ],
)
def test_config_rejects_invalid_urls(url: str) -> None:
    with pytest.raises(ValueError):
        parse_dsh_acp_config({"url": url})


def test_config_url_and_token_env_fallback(monkeypatch) -> None:
    monkeypatch.setenv("CEA_DSH_ACP_URL", " https://env.example/acp ")
    monkeypatch.setenv("CEA_DSH_ACP_TOKEN", " env-token ")
    config = parse_dsh_acp_config({"url": "  ", "token": ""})
    assert config.url == "https://env.example/acp"
    assert config.token == "env-token"


def test_config_missing_url_error_policy() -> None:
    with pytest.raises(ValueError, match="url is required"):
        parse_dsh_acp_config({"on_missing_url": "error"})
    config = parse_dsh_acp_config({"on_missing_url": "skip"})
    assert config.url == ""


def test_config_rejects_unknown_keys() -> None:
    with pytest.raises(ValueError, match="unknown key"):
        parse_dsh_acp_config({"urll": "http://host/acp"})


@pytest.mark.parametrize(
    "headers",
    [
        [],
        {"": "x"},
        {"X": 1},
        {1: "x"},
    ],
)
def test_config_rejects_invalid_headers(headers: Any) -> None:
    with pytest.raises(ValueError):
        parse_dsh_acp_config({"headers": headers})


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("http2", 1),
        ("connect_on_startup", "yes"),
        ("auto_reconnect", 0),
        ("publish_updates", "true"),
        ("console_commands", 1),
        ("verify_tls", ""),
        ("verify_tls", None),
    ],
)
def test_config_strict_booleans(key: str, value: Any) -> None:
    with pytest.raises(ValueError):
        parse_dsh_acp_config({key: value})


@pytest.mark.parametrize(
    "key",
    [
        "connect_timeout",
        "write_timeout",
        "reconnect_delay",
        "reconnect_max_delay",
        "init_timeout",
        "shutdown_timeout",
        "permission_timeout",
    ],
)
@pytest.mark.parametrize("value", [0, -1.0, True, float("nan"), float("inf"), "3"])
def test_config_rejects_invalid_numbers(key: str, value: Any) -> None:
    with pytest.raises(ValueError):
        parse_dsh_acp_config({key: value})


def test_config_reconnect_max_delay_must_not_be_smaller() -> None:
    with pytest.raises(ValueError, match="greater than or equal"):
        parse_dsh_acp_config(
            {"reconnect_delay": 10.0, "reconnect_max_delay": 5.0}
        )


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("on_missing_url", "ignore"),
        ("on_connect_error", "panic"),
        ("default_reasoning_effort", "medium"),
        ("permission_policy", "maybe"),
        ("permission_fallback", "delegate"),
    ],
)
def test_config_enum_validation(key: str, value: str) -> None:
    with pytest.raises(ValueError):
        parse_dsh_acp_config({key: value})


@pytest.mark.parametrize(
    "provider",
    ["", "   ", "guard dsh", "guard/*/permission", "guard?/permission"],
)
def test_config_delegate_requires_valid_provider(provider: str) -> None:
    with pytest.raises(ValueError):
        parse_dsh_acp_config(
            {"permission_policy": "delegate", "permission_provider": provider}
        )


def test_config_delegate_accepts_literal_provider() -> None:
    config = parse_dsh_acp_config(
        {
            "permission_policy": "delegate",
            "permission_provider": "guard/dsh/permission",
        }
    )
    assert config.permission_policy == "delegate"
    assert config.permission_provider == "guard/dsh/permission"


def test_config_prompt_timeout_none() -> None:
    assert parse_dsh_acp_config({"prompt_timeout": None}).prompt_timeout is None
    with pytest.raises(ValueError):
        parse_dsh_acp_config({"prompt_timeout": 0})


def test_config_default_cwd_and_model_values() -> None:
    with pytest.raises(ValueError):
        parse_dsh_acp_config({"default_cwd": "  "})
    with pytest.raises(ValueError):
        parse_dsh_acp_config({"default_model": 1})
    config = parse_dsh_acp_config(
        {"default_cwd": " /work ", "default_model": " sonnet "}
    )
    assert config.default_cwd == "/work"
    assert config.default_model == "sonnet"


def test_redact_url_removes_userinfo() -> None:
    assert (
        redact_url("https://user:pass@example.com/acp?x=1")
        == "https://example.com/acp?x=1"
    )
    assert redact_url("http://example.com/acp") == "http://example.com/acp"
    assert redact_url("") == ""
    config = parse_dsh_acp_config(
        {"url": "https://user:secret@example.com/acp"}
    )
    assert "secret" not in config.display_url
    assert config.display_url == "https://example.com/acp"


def test_config_repr_hides_token_and_headers() -> None:
    config = parse_dsh_acp_config(
        {
            "url": "https://example.com/acp",
            "token": "top-secret-token",
            "headers": {"X-Secret": "header-secret"},
        }
    )
    text = repr(config)
    assert "top-secret-token" not in text
    assert "header-secret" not in text


def test_merged_headers_bearer_injection() -> None:
    config = parse_dsh_acp_config(
        {
            "url": "https://example.com/acp",
            "token": "abc",
            "headers": {"X-Trace": "1"},
        }
    )
    assert config.merged_headers()["Authorization"] == "Bearer abc"
    explicit = parse_dsh_acp_config(
        {
            "url": "https://example.com/acp",
            "token": "abc",
            "headers": {"authorization": "Custom xyz"},
        }
    )
    assert explicit.merged_headers()["authorization"] == "Custom xyz"
    assert "Authorization" not in explicit.merged_headers()


def test_models_are_frozen_and_slotted() -> None:
    status = DshStatus(state="connected")
    with pytest.raises(FrozenInstanceError):
        status.state = "disconnected"  # type: ignore[misc]
    with pytest.raises(AttributeError):
        status.extra = 1  # type: ignore[attr-defined]
    assert DshStatus(state="skipped").tracked_sessions == ()
    assert DshStreamEvent(kind="error", error="x").session_id == ""


# ---------------------------------------------------------------------------
# Client-side permission policies
# ---------------------------------------------------------------------------


def make_client(
    engine: FakeEngine, **overrides: Any
) -> DshAcpClient:
    config = parse_dsh_acp_config(
        {"prompt_timeout": 1.0, **overrides}
    )
    adapter = DshAcpAdapter(engine, config)
    return DshAcpClient(engine, config, adapter)


def tool_call() -> ToolCallUpdate:
    return ToolCallUpdate(
        tool_call_id="tc1",
        title="run command",
        kind="execute",
        raw_input={"command": "ls"},
    )


@pytest.mark.parametrize(
    ("policy", "expected"),
    [
        ("reject", "r1"),
        ("allow_once", "a1"),
        ("allow_always", "a2"),
        ("cancel", None),
    ],
)
async def test_permission_static_policies(
    policy: str, expected: str | None
) -> None:
    engine = FakeEngine()
    client = make_client(engine, permission_policy=policy)
    response = await client.request_permission(
        "s1", tool_call(), permission_options()
    )
    if expected is None:
        assert response.outcome.outcome == "cancelled"
    else:
        assert response.outcome.outcome == "selected"
        assert response.outcome.option_id == expected
    audits = [
        ev.data
        for ev in engine.in_events
        if ev.type == "dsh.permission.handled"
    ]
    assert len(audits) == 1
    assert isinstance(audits[0], DshPermissionAudit)
    assert audits[0].policy == policy
    assert audits[0].option_id == expected


async def test_permission_accepts_mapping_payloads() -> None:
    engine = FakeEngine()
    client = make_client(engine, permission_policy="allow_once")
    response = await client.request_permission(
        "s1",
        {
            "toolCallId": "tc9",
            "title": "mapped",
            "kind": "execute",
            "rawInput": {"x": 1},
        },
        [{"optionId": "opt", "name": "Allow", "kind": "allow_once"}],
    )
    assert response.outcome.outcome == "selected"
    assert response.outcome.option_id == "opt"
    audit = engine.in_events[0].data
    assert audit.tool_call_id == "tc9"
    assert audit.title == "mapped"


async def test_permission_reject_without_reject_option_cancels() -> None:
    engine = FakeEngine()
    client = make_client(engine, permission_policy="reject")
    allow_only = [
        PermissionOption(option_id="a1", name="Allow", kind="allow_once")
    ]
    response = await client.request_permission("s1", tool_call(), allow_only)
    assert response.outcome.outcome == "cancelled"


@pytest.mark.parametrize(
    ("decision", "expected"),
    [
        ("a2", "a2"),
        ("allow_once", "a1"),
        ("allow_always", "a2"),
        ("reject", "r1"),
        ("cancel", None),
    ],
)
async def test_permission_delegate_decisions(
    decision: Any, expected: str | None
) -> None:
    engine = FakeEngine()

    async def provider(_engine: FakeEngine, ctx: DshPermissionRequestContext):
        assert isinstance(ctx, DshPermissionRequestContext)
        assert ctx.session_id == "s1"
        assert ctx.tool_call_id == "tc1"
        assert ctx.kind == "execute"
        assert ctx.options[0].option_id == "a1"
        return decision

    engine.providers["guard/dsh/permission"] = provider
    client = make_client(
        engine,
        permission_policy="delegate",
        permission_provider="guard/dsh/permission",
    )
    response = await client.request_permission(
        "s1", tool_call(), permission_options()
    )
    if expected is None:
        assert response.outcome.outcome == "cancelled"
    else:
        assert response.outcome.option_id == expected


@pytest.mark.parametrize(
    "behavior",
    ["none", "raise", "invalid", "timeout"],
)
async def test_permission_delegate_falls_back(behavior: str) -> None:
    engine = FakeEngine()

    async def provider(_engine: FakeEngine, _ctx: DshPermissionRequestContext):
        if behavior == "none":
            return None
        if behavior == "raise":
            raise RuntimeError("guard offline")
        if behavior == "invalid":
            return object()
        await asyncio.sleep(1)
        return "a1"

    engine.providers["guard/dsh/permission"] = provider
    client = make_client(
        engine,
        permission_policy="delegate",
        permission_provider="guard/dsh/permission",
        permission_timeout=0.02,
        permission_fallback="cancel",
    )
    response = await client.request_permission(
        "s1", tool_call(), permission_options()
    )
    assert response.outcome.outcome == "cancelled"


async def test_permission_delegate_missing_provider_falls_back() -> None:
    engine = FakeEngine()
    client = make_client(
        engine,
        permission_policy="delegate",
        permission_provider="guard/dsh/permission",
        permission_fallback="allow_once",
    )
    response = await client.request_permission(
        "s1", tool_call(), permission_options()
    )
    assert response.outcome.option_id == "a1"


async def test_elicitation_is_declined(caplog) -> None:
    engine = FakeEngine()
    client = make_client(engine)
    caplog.set_level(logging.WARNING, logger="test.dsh_acp")
    response = await client.create_elicitation("confirm?", "form")
    assert response.action == "decline"
    assert any("elicitation" in message for message in log_messages(caplog))


@pytest.mark.parametrize(
    "method_name",
    [
        "read_text_file",
        "write_text_file",
        "create_terminal",
        "terminal_output",
        "release_terminal",
        "wait_for_terminal_exit",
        "kill_terminal",
        "mcp_message",
    ],
)
async def test_unimplemented_client_methods_raise_method_not_found(
    method_name: str,
) -> None:
    engine = FakeEngine()
    client = make_client(engine)
    invocations = {
        "read_text_file": lambda: client.read_text_file("s1", "path"),
        "write_text_file": lambda: client.write_text_file(
            "s1", "path", "content"
        ),
        "create_terminal": lambda: client.create_terminal("s1", "ls"),
        "terminal_output": lambda: client.terminal_output("s1", "t1"),
        "release_terminal": lambda: client.release_terminal("s1", "t1"),
        "wait_for_terminal_exit": lambda: client.wait_for_terminal_exit(
            "s1", "t1"
        ),
        "kill_terminal": lambda: client.kill_terminal("s1", "t1"),
        "mcp_message": lambda: client.mcp_message("server", "req", "method"),
    }
    with pytest.raises(Exception) as excinfo:
        await invocations[method_name]()
    assert getattr(excinfo.value, "code", None) == -32601


async def test_unimplemented_extension_methods_raise() -> None:
    engine = FakeEngine()
    client = make_client(engine)
    with pytest.raises(Exception) as excinfo:
        await client.ext_method("custom", {})
    assert excinfo.value.code == -32601
    with pytest.raises(Exception) as excinfo2:
        await client.ext_notification("custom", {})
    assert excinfo2.value.code == -32601


# ---------------------------------------------------------------------------
# Session update normalization and publishing
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("update", "kind", "text"),
    [
        (AgentMessageChunk(content=TextContentBlock(text="m")), "message", "m"),
        (AgentThoughtChunk(content=TextContentBlock(text="t")), "thought", "t"),
        (ToolCallStart(tool_call_id="x", title="T"), "tool", ""),
        (ToolCallProgress(tool_call_id="x", status="done"), "tool", ""),
        (UsageUpdate(used=1, size=2), "usage", ""),
        (CurrentModeUpdate(current_mode_id="m1"), "mode", ""),
        (ConfigOptionUpdate(config_options=[]), "config", ""),
        (SessionInfoUpdate(title="hi"), "info", ""),
        (
            SessionUpdateNotice(
                severity="warning", title="w", description="d"
            ),
            "notice",
            "w d",
        ),
        (UserMessageChunk(content=TextContentBlock(text="u")), "other", "u"),
    ],
)
async def test_session_update_normalization_and_publish(
    update: Any, kind: str, text: str
) -> None:
    engine = FakeEngine()
    client = make_client(engine, publish_updates=True)
    await client.session_update("s1", update)
    assert len(engine.in_events) == 1
    event = engine.in_events[0]
    assert event.source == "dsh_acp"
    assert isinstance(event.data, DshUpdateEvent)
    assert event.data.kind == kind
    assert event.data.text == text
    expected_type = {
        "message": "dsh.update.message",
        "thought": "dsh.update.thought",
        "tool": "dsh.update.tool",
    }.get(kind, "dsh.update.other")
    assert event.type == expected_type


async def test_session_update_publish_disabled() -> None:
    engine = FakeEngine()
    client = make_client(engine, publish_updates=False)
    await client.session_update(
        "s1", AgentMessageChunk(content=TextContentBlock(text="m"))
    )
    assert engine.in_events == []


async def test_session_update_isolates_consumer_failures(
    monkeypatch, caplog
) -> None:
    engine = FakeEngine()
    client = make_client(engine)
    adapter = client._adapter

    def boom(_session_id: str, _event: Any) -> None:
        raise RuntimeError("consumer down")

    monkeypatch.setattr(adapter, "dispatch_update", boom)
    caplog.set_level(logging.WARNING, logger="test.dsh_acp")
    await client.session_update(
        "s1", AgentMessageChunk(content=TextContentBlock(text="m"))
    )
    assert any("consumer failed" in m for m in log_messages(caplog))
    assert len(engine.in_events) == 1


def test_turn_aggregator_merges_tool_calls_and_usage() -> None:
    agg = TurnAggregator("s1")
    for event in (
        DshUpdateEvent("s1", "message", text="a"),
        DshUpdateEvent("s1", "message", text="b"),
        DshUpdateEvent("s1", "thought", text="c"),
        DshUpdateEvent(
            "s1", "tool", payload={"tool_call_id": "t", "title": "run"}
        ),
        DshUpdateEvent(
            "s1",
            "tool",
            payload={"tool_call_id": "t", "status": "completed"},
        ),
        DshUpdateEvent("s1", "usage", payload={"used": 1}),
    ):
        agg.apply(event)
    result = agg.result("end_turn")
    assert isinstance(result, DshPromptResult)
    assert result.text == "ab"
    assert result.thoughts == "c"
    assert result.tool_calls == (
        DshToolCallSummary(
            tool_call_id="t", title="run", kind=None, status="completed"
        ),
    )
    assert result.usage == {"used": 1}


def test_normalize_update_unknown_is_other() -> None:
    event = normalize_update("s", object())
    assert event.kind == "other"
    assert "update" in event.payload


# ---------------------------------------------------------------------------
# Streamable HTTP loopback: providers, prompt and stream host
# ---------------------------------------------------------------------------


async def test_http_loopback_providers(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)) as bridge:
        adapter = await start_adapter(engine)
        try:
            status = adapter.status()
            assert status.state == "connected"
            assert status.transport == "http"
            assert status.protocol_version == 1
            assert status.agent_name == "fake-dsh"
            assert status.agent_version == "9.9.9"
            assert status.url == "http://dsh.test/acp"
            assert engine.sys_events[0].type == "dsh.status.connected"

            info = await adapter.session_new(model="sonnet")
            assert info.session_id == "s1"
            assert info.cwd == "."
            assert holder[0].set_configs == [("model", "s1", "sonnet")]
            assert "s1" in adapter.status().tracked_sessions

            listed = await adapter.session_list()
            assert isinstance(listed, DshSessionListResult)
            assert listed.sessions[0]["sessionId"] == "saved-1"
            assert listed.next_cursor == "cursor-2"

            resumed = await adapter.session_resume("s9")
            assert resumed.session_id == "s9"
            assert "s9" in adapter.status().tracked_sessions

            options = await adapter.session_set_config(
                "s1", "reasoning_effort", "high"
            )
            assert options == []
            assert ("reasoning_effort", "s1", "high") in holder[0].set_configs

            await adapter.session_cancel("s1")
            await wait_until(lambda: holder[0].cancelled == ["s1"])

            await adapter.session_close("s1")
            assert holder[0].closed == ["s1"]
            assert "s1" not in adapter.status().tracked_sessions

            # The in-memory bridge saw the auth-less headers and URL.
            assert bridge.urls[0] == "http://dsh.test/acp"
            assert bridge.headers[0] == {}
        finally:
            await adapter.shutdown()


async def test_http_loopback_prompt_aggregates_and_publishes(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)) as bridge:
        adapter = await start_adapter(engine, prompt_timeout=5.0)
        try:
            info = await adapter.session_new()
            result = await adapter.prompt("hi", session_id=info.session_id)
            assert result.session_id == info.session_id
            assert result.text == "hello "
            assert result.thoughts == "thinking "
            assert result.stop_reason == "end_turn"
            assert result.tool_calls[0].tool_call_id == "tool-1"
            assert result.tool_calls[0].status == "completed"
            assert result.usage == {"used": 12, "size": 100}

            kinds = [
                ev.data.kind
                for ev in engine.in_events
                if ev.type.startswith("dsh.update.")
            ]
            assert kinds[:3] == ["message", "thought", "tool"]
            assert "usage" in kinds
        finally:
            await adapter.shutdown()


async def test_http_loopback_prompt_creates_and_closes_temp_session(
    monkeypatch,
) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(engine, prompt_timeout=5.0)
        try:
            result = await adapter.prompt("hi")
            assert result.session_id == "s1"
            assert holder[0].new_sessions == ["s1"]
            assert holder[0].closed == ["s1"]
            assert "s1" not in adapter.status().tracked_sessions
        finally:
            await adapter.shutdown()


async def test_http_loopback_prompt_timeout_sends_cancel(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(engine, prompt_timeout=5.0)
        try:
            info = await adapter.session_new()
            agent = holder[0]
            agent.hold = asyncio.Event()
            with pytest.raises(DshTimeoutError):
                await adapter.prompt(
                    "hi", session_id=info.session_id, timeout=0.05
                )
            await wait_until(lambda: info.session_id in agent.cancelled)
        finally:
            await adapter.shutdown()


async def test_http_loopback_same_session_is_serial(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(engine, prompt_timeout=5.0)
        try:
            info = await adapter.session_new()
            agent = holder[0]
            agent.prompt_delay = 0.02
            await asyncio.gather(
                adapter.prompt("one", session_id=info.session_id),
                adapter.prompt("two", session_id=info.session_id),
            )
            assert agent.max_active[info.session_id] == 1
            assert [text for _, text in agent.prompts] == ["one", "two"]
        finally:
            await adapter.shutdown()


async def test_http_loopback_different_sessions_run_concurrently(
    monkeypatch,
) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(engine, prompt_timeout=5.0)
        try:
            first = await adapter.session_new()
            second = await adapter.session_new()
            agent = holder[0]
            agent.barrier = asyncio.Barrier(2)
            results = await asyncio.wait_for(
                asyncio.gather(
                    adapter.prompt("one", session_id=first.session_id),
                    adapter.prompt("two", session_id=second.session_id),
                ),
                timeout=5.0,
            )
            assert {r.session_id for r in results} == {
                first.session_id,
                second.session_id,
            }
            assert agent.max_active_total == 2
        finally:
            await adapter.shutdown()


async def test_http_loopback_permission_reject(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(
            engine, prompt_timeout=5.0, permission_policy="reject"
        )
        try:
            info = await adapter.session_new()
            holder[0].ask_permission = True
            result = await adapter.prompt("hi", session_id=info.session_id)
            assert result.stop_reason == "end_turn"
            response = holder[0].permission_response
            assert response is not None
            assert response.outcome.outcome == "selected"
            assert response.outcome.option_id == "r1"
            audits = [
                ev.data
                for ev in engine.in_events
                if ev.type == "dsh.permission.handled"
            ]
            assert audits and audits[0].option_id == "r1"
        finally:
            await adapter.shutdown()


async def test_http_loopback_monitor_reconnects_after_drop(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)) as bridge:
        adapter = await start_adapter(
            engine,
            auto_reconnect=True,
            reconnect_delay=0.01,
            reconnect_max_delay=0.05,
        )
        monitor = asyncio.create_task(adapter.monitor())
        try:
            connection_id = next(iter(bridge.server._connections))
            assert await bridge.server.handle_delete(
                connection_id=connection_id
            )
            await wait_until(
                lambda: any(
                    ev.type == "dsh.status.disconnected"
                    for ev in engine.sys_events
                ),
                timeout=5.0,
            )
            await wait_until(
                lambda: adapter.status().state == "connected"
                and sum(
                    1
                    for ev in engine.sys_events
                    if ev.type == "dsh.status.connected"
                )
                >= 2,
                timeout=5.0,
            )
            types = [ev.type for ev in engine.sys_events]
            assert types.count("dsh.status.connected") >= 2
            assert "dsh.status.disconnected" in types
            info = next(
                ev.data
                for ev in engine.sys_events
                if ev.type == "dsh.status.disconnected"
            )
            assert info.expected is False
            assert info.transport == "http"
        finally:
            monitor.cancel()
            await asyncio.gather(monitor, return_exceptions=True)
            await adapter.shutdown()


async def test_monitor_publishes_expected_disconnects_without_reconnect() -> None:
    engine = FakeEngine()
    adapter = DshAcpAdapter(
        engine,
        parse_dsh_acp_config(
            {"url": "http://dsh.test/acp", "auto_reconnect": True}
        ),
    )
    monitor = asyncio.create_task(adapter.monitor())
    try:
        adapter._handle_disconnect("intentional stop", True)
        await wait_until(
            lambda: any(
                ev.type == "dsh.status.disconnected"
                for ev in engine.sys_events
            )
        )
        info = next(
            ev.data
            for ev in engine.sys_events
            if ev.type == "dsh.status.disconnected"
        )
        assert info.expected is True
        assert info.reason == "intentional stop"
        assert engine.sys_events[0].type == "dsh.status.disconnected"
    finally:
        monitor.cancel()
        await asyncio.gather(monitor, return_exceptions=True)


async def test_http_loopback_stream_happy_path(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(engine, prompt_timeout=5.0)
        info = await adapter.session_new()
        channel, host_channel = create_connection_pair(
            "dsh/prompt/stream", maxsize=64
        )
        task = asyncio.create_task(
            adapter.prompt_stream(host_channel, session_id=info.session_id)
        )
        try:
            ready = await asyncio.wait_for(channel.recv(), timeout=3.0)
            assert ready.kind == "session_ready"
            assert ready.session_id == info.session_id
            assert isinstance(ready.data, DshSessionInfo)

            await channel.send("hello")
            seen: list[DshStreamEvent] = []
            while True:
                event = await asyncio.wait_for(channel.recv(), timeout=5.0)
                seen.append(event)
                if event.kind == "turn_done":
                    break
            kinds = [event.kind for event in seen]
            assert "update" in kinds
            assert kinds[-1] == "turn_done"
            result = seen[-1].data
            assert result.text == "hello "
            assert result.thoughts == "thinking "
            assert result.stop_reason == "end_turn"
        finally:
            channel.close()
            await asyncio.wait_for(task, timeout=3.0)
            await adapter.shutdown()


async def test_http_loopback_stream_cancel_during_turn(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(engine, prompt_timeout=10.0)
        info = await adapter.session_new()
        channel, host_channel = create_connection_pair(
            "dsh/prompt/stream", maxsize=64
        )
        task = asyncio.create_task(
            adapter.prompt_stream(host_channel, session_id=info.session_id)
        )
        try:
            assert (await asyncio.wait_for(channel.recv(), 3.0)).kind == "session_ready"
            holder[0].hold = asyncio.Event()
            await channel.send("hello")
            # Wait until the turn is actually running (first update arrives).
            update = await asyncio.wait_for(channel.recv(), timeout=5.0)
            assert update.kind == "update"

            await channel.send({"op": "cancel"})
            done = None
            while done is None:
                event = await asyncio.wait_for(channel.recv(), timeout=5.0)
                if event.kind == "turn_done":
                    done = event
            assert done.data.stop_reason == "cancelled"
            assert info.session_id in holder[0].cancelled
        finally:
            channel.close()
            await asyncio.wait_for(task, timeout=3.0)
            await adapter.shutdown()


async def test_http_loopback_stream_set_config_and_errors(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(engine, prompt_timeout=5.0)
        info = await adapter.session_new()
        channel, host_channel = create_connection_pair(
            "dsh/prompt/stream", maxsize=64
        )
        task = asyncio.create_task(
            adapter.prompt_stream(host_channel, session_id=info.session_id)
        )
        try:
            assert (await asyncio.wait_for(channel.recv(), 3.0)).kind == "session_ready"
            await channel.send(
                {"op": "set_config", "config_id": "model", "value": "x"}
            )
            await wait_until(
                lambda: ("model", info.session_id, "x") in holder[0].set_configs
            )

            await channel.send({"op": "bogus"})
            error = await asyncio.wait_for(channel.recv(), timeout=3.0)
            assert error.kind == "error"

            await channel.send({"op": "set_config", "config_id": "", "value": 1})
            error = await asyncio.wait_for(channel.recv(), timeout=3.0)
            assert error.kind == "error"
        finally:
            channel.close()
            await asyncio.wait_for(task, timeout=3.0)
            await adapter.shutdown()


async def test_http_loopback_stream_auto_closes_temp_session(
    monkeypatch,
) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(engine, prompt_timeout=5.0)
        channel, host_channel = create_connection_pair(
            "dsh/prompt/stream", maxsize=64
        )
        task = asyncio.create_task(adapter.prompt_stream(host_channel))
        ready = await asyncio.wait_for(channel.recv(), 3.0)
        session_id = ready.session_id
        assert session_id == "s1"
        channel.close()
        await asyncio.wait_for(task, timeout=3.0)
        assert holder[0].closed == [session_id]
        await adapter.shutdown()


async def test_http_loopback_stream_cancel_task_closes_temp_session(
    monkeypatch,
) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(engine, prompt_timeout=5.0)
        channel, host_channel = create_connection_pair(
            "dsh/prompt/stream", maxsize=64
        )
        task = asyncio.create_task(adapter.prompt_stream(host_channel))
        ready = await asyncio.wait_for(channel.recv(), 3.0)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert holder[0].closed == [ready.session_id]
        await adapter.shutdown()


async def test_http_loopback_stream_can_keep_temp_session(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        adapter = await start_adapter(engine, prompt_timeout=5.0)
        channel, host_channel = create_connection_pair(
            "dsh/prompt/stream", maxsize=64
        )
        task = asyncio.create_task(
            adapter.prompt_stream(host_channel, auto_close_session=False)
        )
        ready = await asyncio.wait_for(channel.recv(), 3.0)
        channel.close()
        await asyncio.wait_for(task, timeout=3.0)
        assert holder[0].closed == []
        assert ready.session_id in adapter.status().tracked_sessions
        await adapter.shutdown()


# ---------------------------------------------------------------------------
# Lazy connection, skipped states and error translation
# ---------------------------------------------------------------------------


async def test_missing_url_skips_and_rejects_calls() -> None:
    engine = FakeEngine()
    config = parse_dsh_acp_config({})
    adapter = DshAcpAdapter(engine, config)
    await adapter.startup()
    assert adapter.status().state == "skipped"
    with pytest.raises(DshNotConnectedError):
        await adapter.prompt("hi")
    with pytest.raises(DshNotConnectedError):
        await adapter.session_new()
    await adapter.shutdown()


async def test_connect_on_startup_false_connects_lazily(monkeypatch) -> None:
    holder: list[LoopbackAgent] = []
    engine = FakeEngine()
    async with HttpBridge(monkeypatch, agent_factory(holder)):
        config = parse_dsh_acp_config(
            {"url": "http://dsh.test/acp", "connect_on_startup": False}
        )
        adapter = DshAcpAdapter(engine, config)
        await adapter.startup()
        assert adapter.status().state == "disconnected"
        assert holder == []
        info = await adapter.session_new()
        assert adapter.status().state == "connected"
        assert info.session_id == "s1"
        await adapter.shutdown()


async def test_transport_wrapper_reports_eof_and_errors() -> None:
    events: list[tuple[str, bool]] = []

    class FakeTransport:
        def __init__(self, result):
            self.result = result

        async def receive(self):
            if isinstance(self.result, Exception):
                raise self.result
            return self.result

        async def send(self, message):
            return None

        async def close(self):
            return None

    observed = _ObservableTransport(
        FakeTransport(None), lambda reason, expected: events.append((reason, expected))
    )
    assert await observed.receive() is None
    # Duplicate EOF on the same transport must not re-fire the disconnect callback.
    assert await observed.receive() is None
    expected_transport = _ObservableTransport(
        FakeTransport(None), lambda reason, expected: events.append((reason, expected))
    )
    expected_transport.mark_expected()
    assert await expected_transport.receive() is None
    failing = _ObservableTransport(
        FakeTransport(RuntimeError("boom")),
        lambda reason, expected: events.append((reason, expected)),
    )
    with pytest.raises(RuntimeError):
        await failing.receive()
    assert len(events) == 3
    assert events[0][1] is False
    assert events[1][1] is True
    assert "boom" in events[2][0]


async def test_rpc_error_translation() -> None:
    engine = FakeEngine()
    adapter = DshAcpAdapter(
        engine, parse_dsh_acp_config({"url": "http://dsh.test/acp"})
    )

    async def raise_rpc():
        from acp import RequestError

        raise RequestError(-32000, "nope", {"x": 1})

    with pytest.raises(DshRpcError) as excinfo:
        await adapter._rpc(raise_rpc)
    assert excinfo.value.code == -32000
    assert excinfo.value.rpc_message == "nope"
    assert excinfo.value.data == {"x": 1}
    assert isinstance(excinfo.value, DshAcpError)

    async def raise_transport():
        raise OSError("network down")

    with pytest.raises(DshTransportError):
        await adapter._rpc(raise_transport)

    async def raise_timeout():
        raise TimeoutError("slow")

    with pytest.raises(DshTimeoutError):
        await adapter._rpc(raise_timeout)


# ---------------------------------------------------------------------------
# WebSocket branch and HTTP client options
# ---------------------------------------------------------------------------


def install_fake_ws(monkeypatch):
    captured: list[dict[str, Any]] = []
    agents: list[LoopbackAgent] = []
    servers: list[Any] = []

    async def fake_ws(url, *, headers=None, cookie_store=None):
        captured.append(
            {"url": url, "headers": headers, "cookie_store": cookie_store}
        )
        client_t, server_t = memory_transport_pair()
        server_conn = AgentSideConnection(
            agent_factory(agents), server_t
        )
        servers.append(server_conn)
        return client_t

    monkeypatch.setattr(adapter_module, "create_websocket_stream", fake_ws)
    return captured, agents, servers


async def test_ws_branch_connects_and_reuses_cookie_store(monkeypatch) -> None:
    captured, agents, _servers = install_fake_ws(monkeypatch)
    engine = FakeEngine()
    config = parse_dsh_acp_config(
        {"url": "ws://dsh.test/acp", "token": "abc"}
    )
    adapter = DshAcpAdapter(engine, config)
    await adapter.startup()
    try:
        status = adapter.status()
        assert status.state == "connected"
        assert status.transport == "ws"
        assert captured[0]["url"] == "ws://dsh.test/acp"
        assert captured[0]["headers"]["Authorization"] == "Bearer abc"
        first_store = captured[0]["cookie_store"]
        assert first_store is adapter._ws_cookie_store

        info = await adapter.session_new()
        result = await adapter.prompt("hi", session_id=info.session_id)
        assert result.text == "hello "

        await adapter.reconnect()
        assert len(captured) == 2
        assert captured[1]["cookie_store"] is first_store
    finally:
        await adapter.shutdown()


async def test_wss_with_non_default_verify_tls_warns(
    monkeypatch, caplog
) -> None:
    captured, _agents, _servers = install_fake_ws(monkeypatch)
    engine = FakeEngine()
    config = parse_dsh_acp_config(
        {"url": "wss://dsh.test/acp", "verify_tls": False}
    )
    adapter = DshAcpAdapter(engine, config)
    caplog.set_level(logging.WARNING, logger="test.dsh_acp")
    await adapter.startup()
    try:
        assert captured[0]["url"] == "wss://dsh.test/acp"
        assert any(
            "verify_tls" in message for message in log_messages(caplog)
        )
    finally:
        await adapter.shutdown()


async def test_http_client_options() -> None:
    engine = FakeEngine()
    config = parse_dsh_acp_config(
        {
            "url": "https://dsh.test/acp",
            "http2": False,
            "verify_tls": False,
            "connect_timeout": 1.0,
            "write_timeout": 2.0,
        }
    )
    adapter = DshAcpAdapter(engine, config)
    client = adapter._build_http_client()
    try:
        assert client.timeout.connect == 1.0
        assert client.timeout.read is None
        assert client.timeout.write == 2.0
        assert client.timeout.pool == 1.0
    finally:
        await client.aclose()


async def test_http_transport_receives_merged_auth_headers(
    monkeypatch,
) -> None:
    captured: list[dict[str, Any]] = []

    class DummyTransport:
        async def send(self, message):
            return None

        async def receive(self):
            return None

        async def close(self):
            return None

    def fake_create(url, *, client=None, headers=None):
        captured.append({"url": url, "headers": headers, "client": client})
        return DummyTransport()

    monkeypatch.setattr(adapter_module, "create_http_stream", fake_create)
    engine = FakeEngine()
    config = parse_dsh_acp_config(
        {
            "url": "https://dsh.test/acp",
            "token": "secret-token",
            "headers": {"X-Trace": "1"},
        }
    )
    adapter = DshAcpAdapter(engine, config)
    await adapter._build_transport()
    assert captured[0]["headers"] == {
        "X-Trace": "1",
        "Authorization": "Bearer secret-token",
    }
    assert "secret-token" not in repr(config)
    await adapter._teardown(expected=True)


# ---------------------------------------------------------------------------
# Optional /dsh console commands
# ---------------------------------------------------------------------------


def make_command_engine() -> tuple[FakeEngine, Any]:
    engine = FakeEngine()
    adapter = type("Adapter", (), {})()
    adapter.console_session_id = None
    engine._dsh_acp_adapter = adapter
    return engine, adapter


async def run_command(engine: FakeEngine, text: str) -> InEvent:
    event = InEvent(type="console.input", source="console", data=text)
    await on_console_dsh_command(engine, event)
    return event


async def test_console_help_and_prefix_stop_propagation(caplog) -> None:
    engine, adapter = make_command_engine()
    caplog.set_level(logging.INFO, logger="test.dsh_acp")
    event = await run_command(engine, "/dsh help")
    assert event.stopped is True
    messages = "\n".join(log_messages(caplog))
    assert "/dsh status" in messages
    assert "(none)" in messages

    plain = InEvent(type="console.input", source="console", data="hello")
    await on_console_dsh_command(engine, plain)
    assert plain.stopped is False
    assert adapter.console_session_id is None


async def test_console_status_and_reconnect(caplog) -> None:
    engine, _adapter = make_command_engine()
    calls: list[str] = []

    async def status(_engine):
        calls.append("status")
        return DshStatus(
            state="connected",
            url="http://host/acp",
            transport="http",
            protocol_version=1,
            agent_name="dsh",
            agent_version="1.0",
            tracked_sessions=("s1",),
        )

    async def reconnect(_engine):
        calls.append("reconnect")
        return DshStatus(state="connected", transport="http")

    engine.providers["dsh/status"] = status
    engine.providers["dsh/reconnect"] = reconnect
    caplog.set_level(logging.INFO, logger="test.dsh_acp")

    await run_command(engine, "/dsh status")
    await run_command(engine, "/dsh reconnect")
    assert calls == ["status", "reconnect"]
    messages = "\n".join(log_messages(caplog))
    assert "state=connected" in messages
    assert "dsh 1.0" in messages
    assert "reconnected" in messages


async def test_console_new_sessions_use_close_cancel(caplog) -> None:
    engine, adapter = make_command_engine()
    calls: list[tuple[str, Any]] = []

    async def new(_engine, *, cwd=None):
        calls.append(("new", cwd))
        return DshSessionInfo(session_id="s-new", cwd=cwd or ".")

    async def sessions(_engine):
        calls.append(("sessions", None))
        return DshSessionListResult(
            sessions=({"sessionId": "s-new", "cwd": "/tmp"},),
            next_cursor="c2",
        )

    async def resume(_engine, session_id, *, cwd=None):
        calls.append(("resume", session_id))
        return DshSessionInfo(session_id=session_id, cwd=cwd or ".")

    async def close(_engine, session_id):
        calls.append(("close", session_id))

    async def cancel(_engine, session_id):
        calls.append(("cancel", session_id))

    engine.providers.update(
        {
            "dsh/session/new": new,
            "dsh/session/list": sessions,
            "dsh/session/resume": resume,
            "dsh/session/close": close,
            "dsh/session/cancel": cancel,
        }
    )
    caplog.set_level(logging.INFO, logger="test.dsh_acp")

    await run_command(engine, "/dsh new /work")
    assert adapter.console_session_id == "s-new"
    await run_command(engine, "/dsh sessions")
    await run_command(engine, "/dsh use s-other")
    assert adapter.console_session_id == "s-other"
    await run_command(engine, "/dsh cancel")
    await run_command(engine, "/dsh close")
    assert adapter.console_session_id is None

    assert calls == [
        ("new", "/work"),
        ("sessions", None),
        ("resume", "s-other"),
        ("cancel", "s-other"),
        ("close", "s-other"),
    ]
    messages = "\n".join(log_messages(caplog))
    assert "s-new" in messages
    assert "next_cursor=c2" in messages


@pytest.mark.parametrize("text", ["/dsh hi", "/dsh ask hi"])
async def test_console_prompt_commands(text: str, caplog) -> None:
    engine, adapter = make_command_engine()
    prompts: list[tuple[str, str | None]] = []

    async def new(_engine):
        return DshSessionInfo(session_id="s1", cwd=".")

    async def prompt(_engine, message, *, session_id=None):
        prompts.append((message, session_id))
        return DshPromptResult(
            session_id=session_id or "",
            text="reply text",
            thoughts="",
            stop_reason="end_turn",
        )

    engine.providers["dsh/session/new"] = new
    engine.providers["dsh/prompt"] = prompt
    caplog.set_level(logging.INFO, logger="test.dsh_acp")

    await run_command(engine, text)
    assert adapter.console_session_id == "s1"
    assert prompts == [("hi", "s1")]
    messages = "\n".join(log_messages(caplog))
    assert "reply text" in messages
    assert "end_turn" in messages


async def test_console_command_failures_are_logged(caplog) -> None:
    engine, _adapter = make_command_engine()

    async def boom(_engine):
        raise RuntimeError("backend down")

    engine.providers["dsh/status"] = boom
    caplog.set_level(logging.ERROR, logger="test.dsh_acp")
    event = await run_command(engine, "/dsh status")
    assert event.stopped is True
    assert any("command failed" in message for message in log_messages(caplog))


async def test_console_missing_adapter_warns(caplog) -> None:
    engine = FakeEngine()
    engine._dsh_acp_adapter = None
    caplog.set_level(logging.WARNING, logger="test.dsh_acp")
    event = await run_command(engine, "/dsh help")
    assert event.stopped is True
    assert any("not available" in message for message in log_messages(caplog))


# ---------------------------------------------------------------------------
# Load-time registration, console switch and engine isolation
# ---------------------------------------------------------------------------


def test_load_registers_events_callbacks_endpoints(make_profile) -> None:
    profile = make_profile()
    install_dsh_module(profile)
    write_modules(profile, {"dsh_acp": {}})

    registry = load_profile_modules(profile, load_profile_config(profile))

    for event in (
        "dsh.status.connected",
        "dsh.status.disconnected",
        "dsh.update.message",
        "dsh.update.thought",
        "dsh.update.tool",
        "dsh.update.other",
        "dsh.permission.handled",
    ):
        assert event in registry.events.codes
        assert registry.events.owners[event] == "dsh_acp"

    assert [entry.resource_id for entry in registry.startups] == [
        "startup:startup_dsh_acp@dsh_acp"
    ]
    assert [entry.resource_id for entry in registry.inputs] == [
        "input:monitor_dsh_acp@dsh_acp"
    ]
    assert [entry.resource_id for entry in registry.shutdowns] == [
        "shutdown:shutdown_dsh_acp@dsh_acp"
    ]
    assert set(registry.providers) == {
        "dsh/status",
        "dsh/reconnect",
        "dsh/session/new",
        "dsh/session/list",
        "dsh/session/resume",
        "dsh/session/close",
        "dsh/session/set_config",
        "dsh/session/cancel",
        "dsh/prompt",
    }
    assert set(registry.hosts) == {"dsh/prompt/stream"}
    assert registry.hosts["dsh/prompt/stream"].maxsize == 64
    assert registry.handlers == []


def test_load_registers_console_handler_only_when_enabled(make_profile) -> None:
    profile = make_profile()
    install_dsh_module(profile)
    write_modules(profile, {"dsh_acp": {"console_commands": True}})

    registry = load_profile_modules(profile, load_profile_config(profile))

    assert [
        entry.resource_id for entry in registry.handlers
    ] == ["handler:on_console_dsh_command@dsh_acp"]
    handler = registry.handlers[0]
    assert handler.event == "console.input"
    assert handler.bus == Bus.IN
    assert handler.stage == cera.Stage.S1


def test_load_fails_fast_on_invalid_config(make_profile) -> None:
    profile = make_profile()
    install_dsh_module(profile)
    write_modules(profile, {"dsh_acp": {"bogus": True}})
    with pytest.raises(ValueError, match="unknown key"):
        load_profile_modules(profile, load_profile_config(profile))


def test_load_fails_fast_on_missing_url_error(make_profile) -> None:
    profile = make_profile()
    install_dsh_module(profile)
    write_modules(profile, {"dsh_acp": {"on_missing_url": "error"}})
    with pytest.raises(ValueError, match="url is required"):
        load_profile_modules(profile, load_profile_config(profile))


def test_engine_run_with_skipped_url_starts_and_stops(make_profile, caplog) -> None:
    profile = make_profile(
        modules={
            "zz_stopper": """
                import cera

                async def stop(engine, ev):
                    await engine.stop()

                cera.add_handler("system.startup", stop, bus=cera.Bus.SYS)
            """
        }
    )
    install_dsh_module(profile)
    write_modules(profile, {"dsh_acp": {}})
    caplog.set_level(logging.WARNING, logger="cera.dsh_acp")

    engine = Engine(profile)
    asyncio.run(asyncio.wait_for(engine.run(), timeout=5.0))

    assert engine._dsh_acp_adapter is None
    assert any("skipped" in message for message in log_messages(caplog))


def test_engine_run_with_console_commands_true(make_profile) -> None:
    profile = make_profile(
        modules={
            "aaa_console_stub": """
                import cera

                cera.add_event("console.input")
            """,
            "zz_stopper": """
                import cera

                async def stop(engine, ev):
                    await engine.stop()

                cera.add_handler("system.startup", stop, bus=cera.Bus.SYS)
            """,
        }
    )
    install_dsh_module(profile)
    write_modules(
        profile, {"dsh_acp": {"console_commands": True, "url": ""}}
    )

    engine = Engine(profile)
    asyncio.run(asyncio.wait_for(engine.run(), timeout=5.0))
    # The module loaded and shut down cleanly even without a real ACP server.
    assert engine._dsh_acp_adapter is None


def test_direct_import_guard_and_engine_isolation() -> None:
    import cea.module.dsh_acp as package

    assert package._DSH_ACP_CONFIG is None

    config = parse_dsh_acp_config(
        {"url": "http://dsh.test/acp", "connect_on_startup": False}
    )
    first = DshAcpAdapter(FakeEngine("isolation.one"), config)
    second = DshAcpAdapter(FakeEngine("isolation.two"), config)
    first._track_session("a")
    second._track_session("b")
    first.console_session_id = "a"
    second.console_session_id = "b"
    assert first._sessions == {"a"}
    assert second._sessions == {"b"}
    assert first._session_locks is not second._session_locks
    assert first._ws_cookie_store is not second._ws_cookie_store
    assert first.console_session_id != second.console_session_id


def test_command_help_constant_mentions_all_subcommands() -> None:
    for token in (
        "/dsh status",
        "/dsh reconnect",
        "/dsh new",
        "/dsh sessions",
        "/dsh use",
        "/dsh close",
        "/dsh cancel",
        "/dsh ask",
    ):
        assert token in COMMAND_HELP


# ---------------------------------------------------------------------------
# Code-review hardening regression tests
# ---------------------------------------------------------------------------


def test_config_repr_redacts_url_userinfo_and_secrets() -> None:
    config = parse_dsh_acp_config(
        {
            "url": "https://alice:super-secret@dsh.example/acp",
            "token": "tok-12345",
            "headers": {"Authorization": "Bearer hdr-98765"},
        }
    )
    rendered = repr(config)
    assert "super-secret" not in rendered
    assert "alice" not in rendered
    assert "tok-12345" not in rendered
    assert "hdr-98765" not in rendered
    assert "https://dsh.example/acp" in rendered


async def test_safe_error_redacts_token_auth_header_and_formatted_urls() -> None:
    from acp import RequestError

    engine = FakeEngine("redact.test")
    config = parse_dsh_acp_config(
        {
            "url": "https://alice:pw123@dsh.example:443/acp",
            "token": "tok-secret-xyz",
            "headers": {"Authorization": "Bearer hdr-secret-abc"},
        }
    )
    adapter = DshAcpAdapter(engine, config)

    # URL formatted without explicit :443 plus embedded secrets in error text.
    raw_msg = (
        "connect failed to https://alice:pw123@dsh.example/acp?x=1 "
        "token=tok-secret-xyz auth=Bearer hdr-secret-abc"
    )
    redacted = adapter._safe_error(RuntimeError(raw_msg))
    assert "pw123" not in redacted
    assert "tok-secret-xyz" not in redacted
    assert "hdr-secret-abc" not in redacted
    assert "https://dsh.example/acp?x=1" in redacted

    # DshRpcError translation must also redact secrets.
    translated = adapter._translate(
        RequestError(-32000, f"denied for {raw_msg}")
    )
    assert isinstance(translated, DshRpcError)
    assert "pw123" not in str(translated)
    assert "tok-secret-xyz" not in translated.rpc_message
    assert "hdr-secret-abc" not in translated.rpc_message

    # Disconnect info reason must also be redacted.
    adapter._handle_disconnect(raw_msg, expected=False)
    assert adapter._disconnect_info is not None
    assert "pw123" not in adapter._disconnect_info.reason
    assert "tok-secret-xyz" not in adapter._disconnect_info.reason
    assert "hdr-secret-abc" not in adapter._disconnect_info.reason


async def test_reconnect_after_shutdown_is_rejected() -> None:
    engine = FakeEngine("shutdown.reconnect")
    config = parse_dsh_acp_config(
        {"url": "http://dsh.test/acp", "connect_on_startup": False}
    )
    adapter = DshAcpAdapter(engine, config)
    await adapter.shutdown()
    with pytest.raises(DshNotConnectedError, match="shutting down"):
        await adapter.reconnect()


async def test_monitor_does_not_clobber_manual_reconnect_or_stale_disconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = FakeEngine("monitor.race")
    config = parse_dsh_acp_config(
        {
            "url": "http://dsh.test/acp",
            "connect_on_startup": False,
            "auto_reconnect": True,
            "reconnect_delay": 0.08,
            "reconnect_max_delay": 0.2,
        }
    )
    adapter = DshAcpAdapter(engine, config)
    connect_calls: list[bool] = []

    async def fake_connect(*, force: bool = False) -> DshStatus:
        connect_calls.append(force)
        if not force and adapter._state == "connected" and adapter._conn is not None:
            return adapter.status()
        adapter._conn_gen += 1
        adapter._conn = object()
        adapter._state = "connected"
        adapter._disconnect_info = None
        adapter._disconnected_event.clear()
        return adapter.status()

    monkeypatch.setattr(adapter, "connect", fake_connect)

    # Initial connection (gen=1), then unexpected disconnect triggers monitor backoff.
    await adapter.connect()
    gen1 = adapter._conn_gen
    monitor_task = asyncio.create_task(adapter.monitor())
    try:
        adapter._handle_disconnect("sse dropped", expected=False, gen=gen1)
        await asyncio.sleep(0.02)
        # User manually reconnects while monitor is sleeping in backoff!
        await adapter.reconnect()
        gen2 = adapter._conn_gen
        assert gen2 == gen1 + 1
        # A stale disconnect from gen1 must be ignored completely.
        adapter._handle_disconnect("stale eof", expected=False, gen=gen1)
        assert adapter._state == "connected"
        # Wait past monitor backoff; monitor must NOT tear down the healthy gen2 connection.
        await asyncio.sleep(0.12)
        assert adapter._conn_gen == gen2
        assert adapter._state == "connected"
    finally:
        await adapter.shutdown()
        monitor_task.cancel()
        await asyncio.gather(monitor_task, return_exceptions=True)


async def test_missing_optional_acp_dependency_still_skips_when_url_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cea.module.dsh_acp import adapter as dsh_adapter_mod

    monkeypatch.setattr(dsh_adapter_mod, "connect_to_agent", None)
    engine = FakeEngine("no.acp.skip")
    adapter = DshAcpAdapter(engine, parse_dsh_acp_config({}))
    await adapter.startup()
    assert adapter.status().state == "skipped"
    with pytest.raises(DshNotConnectedError):
        await adapter.prompt("hello")

    # With a URL configured and acp missing, connect raises a clear DshTransportError.
    engine2 = FakeEngine("no.acp.url")
    adapter2 = DshAcpAdapter(
        engine2,
        parse_dsh_acp_config(
            {"url": "http://dsh.test/acp", "connect_on_startup": False}
        ),
    )
    with pytest.raises(DshTransportError, match="agent-client-protocol"):
        await adapter2.connect()


async def test_httpx_timeout_and_ws_timeout_translate_to_dsh_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import httpx2
    from cea.module.dsh_acp import adapter as dsh_adapter_mod

    engine = FakeEngine("timeout.map")
    adapter = DshAcpAdapter(
        engine,
        parse_dsh_acp_config(
            {"url": "http://dsh.test/acp", "connect_on_startup": False}
        ),
    )
    translated = adapter._translate(httpx2.ConnectTimeout("timed out"))
    assert isinstance(translated, DshTimeoutError)

    async def slow_ws(*args: Any, **kwargs: Any) -> Any:
        await asyncio.sleep(5.0)

    monkeypatch.setattr(dsh_adapter_mod, "create_websocket_stream", slow_ws)
    ws_adapter = DshAcpAdapter(
        FakeEngine("ws.timeout"),
        parse_dsh_acp_config(
            {
                "url": "ws://dsh.test/acp",
                "connect_timeout": 0.02,
                "connect_on_startup": False,
            }
        ),
    )
    with pytest.raises(DshTimeoutError, match="WebSocket connect timed out"):
        await ws_adapter.connect()


async def test_on_connect_error_error_aborts_startup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = FakeEngine("connect.err")
    adapter = DshAcpAdapter(
        engine,
        parse_dsh_acp_config(
            {"url": "http://dsh.test/acp", "on_connect_error": "error"}
        ),
    )

    async def fail_connect(*, force: bool = False) -> DshStatus:
        raise DshTransportError("connection refused")

    monkeypatch.setattr(adapter, "connect", fail_connect)
    with pytest.raises(DshTransportError, match="connection refused"):
        await adapter.startup()


def test_plan_updates_normalization_including_plan_removed_plan_id() -> None:
    from acp.schema import (
        AgentPlanContentUpdate,
        AgentPlanRemovedUpdate,
        AgentPlanUpdate,
        PlanEntry,
        PlanUpdateItems,
    )

    ev_list = normalize_update(
        "s1",
        AgentPlanUpdate(
            entries=[
                PlanEntry(content="step 1", priority="high", status="in_progress")
            ]
        ),
    )
    assert ev_list.kind == "plan"
    assert len(ev_list.payload["entries"]) == 1

    ev_content = normalize_update(
        "s1",
        AgentPlanContentUpdate(
            plan=PlanUpdateItems(
                plan_id="plan-1",
                entries=[
                    PlanEntry(content="step 1", priority="high", status="completed")
                ],
            )
        ),
    )
    assert ev_content.kind == "plan"
    assert ev_content.payload["plan"]["planId"] == "plan-1"

    ev_removed = normalize_update(
        "s1", AgentPlanRemovedUpdate(plan_id="plan-1")
    )
    assert ev_removed.kind == "plan"
    assert ev_removed.payload["plan_id"] == "plan-1"


async def test_session_new_rolls_back_session_if_set_config_fails() -> None:
    closed: list[str] = []

    class FakeConn:
        async def new_session(self, **kwargs: Any) -> Any:
            return SimpleNamespace(session_id="sess-rollback", config_options=[])

        async def set_config_option(self, **kwargs: Any) -> Any:
            raise RuntimeError("unsupported model")

        async def close_session(self, *, session_id: str) -> None:
            closed.append(session_id)

    engine = FakeEngine("rollback.test")
    adapter = DshAcpAdapter(
        engine,
        parse_dsh_acp_config(
            {
                "url": "http://dsh.test/acp",
                "connect_on_startup": False,
                "default_model": "bad-model",
            }
        ),
    )
    adapter._conn = FakeConn()
    adapter._state = "connected"

    with pytest.raises(DshTransportError, match="unsupported model"):
        await adapter.session_new()
    assert closed == ["sess-rollback"]
    assert "sess-rollback" not in adapter._sessions


async def test_prompt_external_cancel_sends_cancel_and_closes_temp_session() -> None:
    started = asyncio.Event()
    cancelled: list[str] = []
    closed: list[str] = []

    class FakeConn:
        async def new_session(self, **kwargs: Any) -> Any:
            return SimpleNamespace(session_id="temp-cancel", config_options=[])

        async def prompt(self, **kwargs: Any) -> Any:
            started.set()
            await asyncio.sleep(10.0)

        async def cancel(self, *, session_id: str) -> None:
            cancelled.append(session_id)

        async def close_session(self, *, session_id: str) -> None:
            closed.append(session_id)

    engine = FakeEngine("prompt.cancel")
    adapter = DshAcpAdapter(
        engine,
        parse_dsh_acp_config(
            {"url": "http://dsh.test/acp", "connect_on_startup": False}
        ),
    )
    adapter._conn = FakeConn()
    adapter._state = "connected"

    task = asyncio.create_task(adapter.prompt("slow request"))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cancelled == ["temp-cancel"]
    assert closed == ["temp-cancel"]
    assert "temp-cancel" not in adapter._sessions


async def test_prompt_existing_session_serializes_set_config_inside_lock() -> None:
    order: list[str] = []
    first_started = asyncio.Event()
    release_first = asyncio.Event()

    class FakeConn:
        async def set_config_option(self, *, config_id: str, value: Any, **kwargs: Any) -> Any:
            order.append(f"set_config:{value}")
            return SimpleNamespace(config_options=[])

        async def prompt(self, *, prompt: Any, **kwargs: Any) -> Any:
            text = prompt[0].text
            order.append(f"prompt_start:{text}")
            if text == "first":
                first_started.set()
                await release_first.wait()
            order.append(f"prompt_end:{text}")
            return SimpleNamespace(stop_reason="end_turn", usage=None)

    engine = FakeEngine("prompt.lock.config")
    adapter = DshAcpAdapter(
        engine,
        parse_dsh_acp_config(
            {"url": "http://dsh.test/acp", "connect_on_startup": False}
        ),
    )
    adapter._conn = FakeConn()
    adapter._state = "connected"

    t1 = asyncio.create_task(adapter.prompt("first", session_id="s1"))
    await first_started.wait()
    t2 = asyncio.create_task(
        adapter.prompt("second", session_id="s1", model="pro-model")
    )
    await asyncio.sleep(0.02)
    # set_config for t2 must NOT have executed before t1 finishes!
    assert order == ["prompt_start:first"]
    release_first.set()
    await asyncio.gather(t1, t2)
    assert order == [
        "prompt_start:first",
        "prompt_end:first",
        "set_config:pro-model",
        "prompt_start:second",
        "prompt_end:second",
    ]


async def test_prompt_stream_reused_session_options_backpressure_and_turn_timeout() -> None:
    from cera.connection import create_connection_pair

    class FakeConn:
        async def set_config_option(self, **kwargs: Any) -> Any:
            return SimpleNamespace(
                config_options=[{"id": "model", "currentValue": "pro"}]
            )

        async def prompt(self, *, session_id: str, **kwargs: Any) -> Any:
            await asyncio.sleep(5.0)

        async def cancel(self, *, session_id: str) -> None:
            return None

    engine = FakeEngine("stream.edge")
    adapter = DshAcpAdapter(
        engine,
        parse_dsh_acp_config(
            {"url": "http://dsh.test/acp", "connect_on_startup": False}
        ),
    )
    adapter._conn = FakeConn()
    adapter._state = "connected"

    client_conn, host_conn = create_connection_pair(
        "dsh/prompt/stream", maxsize=128
    )
    host_task = asyncio.create_task(
        adapter.prompt_stream(
            host_conn,
            session_id="existing-1",
            model="pro",
            turn_timeout=0.03,
        )
    )
    try:
        ready = await asyncio.wait_for(client_conn.recv(), timeout=2.0)
        assert ready.kind == "session_ready"
        assert ready.data.config_options == (
            {"id": "model", "currentValue": "pro"},
        )

        # Saturate internal stream queue beyond 64 items: oldest dropped without blocking.
        queue = adapter._stream_queues["existing-1"][0]
        for idx in range(70):
            adapter.dispatch_update(
                "existing-1",
                DshUpdateEvent(session_id="existing-1", kind="message", text=f"c{idx}"),
            )
        assert queue.qsize() <= 64

        # Trigger a turn timeout and confirm an error stream event arrives.
        await client_conn.send("slow turn")
        error_event = None
        for _ in range(80):
            ev = await asyncio.wait_for(client_conn.recv(), timeout=2.0)
            if ev.kind == "error":
                error_event = ev
                break
        assert error_event is not None
        assert "timed out" in (error_event.error or "")
    finally:
        client_conn.close()
        await asyncio.wait_for(host_task, timeout=2.0)


async def test_console_command_edge_cases(caplog: pytest.LogCaptureFixture) -> None:
    from cea.module.dsh_acp.commands import on_console_dsh_command

    engine = FakeEngine("cmd.edge")
    adapter = DshAcpAdapter(
        engine,
        parse_dsh_acp_config(
            {"url": "http://dsh.test/acp", "connect_on_startup": False}
        ),
    )
    engine._dsh_acp_adapter = adapter
    caplog.set_level(logging.INFO, logger="cmd.edge")

    # Non-matching prefixes must NOT be intercepted.
    for text in ("/dsh2", "/dshfoo bar", "hello /dsh"):
        ev = InEvent(type="console.input", source="console", data=text)
        await on_console_dsh_command(engine, ev)
        assert ev.stopped is False

    # Bare /dsh, whitespace-only /dsh, /dsh ?, missing args, and no-session close/cancel.
    for text in (
        "/dsh",
        "/dsh   ",
        "/dsh ?",
        "/dsh use",
        "/dsh ask",
        "/dsh close",
        "/dsh cancel",
    ):
        ev = InEvent(type="console.input", source="console", data=text)
        await on_console_dsh_command(engine, ev)
        assert ev.stopped is True

    messages = "\n".join(log_messages(caplog))
    assert "usage: /dsh use <session_id>" in messages
    assert "usage: /dsh ask <text>" in messages
    assert "no console session to close" in messages
    assert "no console session to cancel" in messages
