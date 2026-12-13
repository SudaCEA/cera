"""ACP ``Client`` callbacks and per-turn aggregation for ``dsh_acp``.

The callbacks run on the SDK receive task.  Everything that fans out an update
(round aggregators, stream queues and ``Bus.IN`` publishing) is wrapped in
defensive try/except blocks so a faulty consumer can never stall or break the
transport receive loop.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

try:  # optional `[dsh-acp]` dependency
    from acp import RequestError
    from acp.meta import CLIENT_METHODS
    from acp.schema import (
        AgentMessageChunk,
        AgentPlanContentUpdate,
        AgentPlanRemovedUpdate,
        AgentPlanUpdate,
        AgentThoughtChunk,
        AllowedOutcome,
        ConfigOptionUpdate,
        CurrentModeUpdate,
        DeclineElicitationResponse,
        DeniedOutcome,
        PermissionOption,
        RequestPermissionResponse,
        SessionInfoUpdate,
        SessionUpdateNotice,
        TextContentBlock,
        ToolCallProgress,
        ToolCallStart,
        ToolCallUpdate,
        UsageUpdate,
        UserMessageChunk,
    )
except ImportError:  # pragma: no cover - exercised only without the extra
    RequestError = None  # type: ignore[assignment,misc]
    CLIENT_METHODS = {}  # type: ignore[assignment]
    AgentMessageChunk = AgentPlanContentUpdate = AgentPlanRemovedUpdate = ()  # type: ignore[assignment,misc]
    AgentPlanUpdate = AgentThoughtChunk = AllowedOutcome = ()  # type: ignore[assignment,misc]
    ConfigOptionUpdate = CurrentModeUpdate = DeclineElicitationResponse = ()  # type: ignore[assignment,misc]
    DeniedOutcome = PermissionOption = RequestPermissionResponse = ()  # type: ignore[assignment,misc]
    SessionInfoUpdate = SessionUpdateNotice = TextContentBlock = ()  # type: ignore[assignment,misc]
    ToolCallProgress = ToolCallStart = ToolCallUpdate = ()  # type: ignore[assignment,misc]
    UsageUpdate = UserMessageChunk = ()  # type: ignore[assignment,misc]
from cera.types import InEvent

from .types import (
    DshPermissionAudit,
    DshPermissionOption,
    DshPermissionRequestContext,
    DshPromptResult,
    DshToolCallSummary,
    DshUpdateEvent,
)

if TYPE_CHECKING:
    import cera

    from .adapter import DshAcpAdapter
    from .types import DshAcpConfig

__all__ = ["DshAcpClient", "TurnAggregator", "EVENT_BY_KIND", "normalize_update"]

#: Mapping from normalized ``DshUpdateEvent.kind`` to the ``Bus.IN`` event type.
EVENT_BY_KIND: dict[str, str] = {
    "message": "dsh.update.message",
    "thought": "dsh.update.thought",
    "tool": "dsh.update.tool",
}

_DEFAULT_UPDATE_EVENT = "dsh.update.other"

_ALLOW_ONCE_KINDS = ("allow_once", "allow_always")
_ALLOW_ALWAYS_KINDS = ("allow_always", "allow_once")
_REJECT_KINDS = ("reject_once", "reject_always")


def _dump(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        try:
            return value.model_dump(
                mode="json", by_alias=True, exclude_none=True
            )
        except Exception:  # pragma: no cover - defensive
            return repr(value)
    return value


def _content_text(update: Any) -> str:
    content = getattr(update, "content", None)
    if isinstance(content, TextContentBlock):
        return content.text
    if isinstance(content, str):
        return content
    text = getattr(content, "text", None)
    return text if isinstance(text, str) else ""


def _tool_payload(update: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "tool_call_id": str(getattr(update, "tool_call_id", "")),
    }
    for name in ("title", "name", "kind", "status"):
        value = getattr(update, name, None)
        if value is not None:
            payload[name] = _dump(value)
    for name in ("raw_input", "raw_output"):
        value = getattr(update, name, None)
        if value is not None:
            payload[name] = _dump(value)
    return payload


def normalize_update(session_id: str, update: Any) -> DshUpdateEvent:
    """Normalize one SDK session update into an immutable ``DshUpdateEvent``."""

    if isinstance(update, AgentMessageChunk):
        kind = "message"
        text = _content_text(update)
    elif isinstance(update, AgentThoughtChunk):
        kind = "thought"
        text = _content_text(update)
    elif isinstance(update, UserMessageChunk):
        # User echoes are not agent output; keep them off the message stream
        # so they never pollute the aggregated reply text.
        kind = "other"
        text = _content_text(update)
    elif isinstance(update, (ToolCallStart, ToolCallProgress)):
        kind = "tool"
        text = ""
    elif isinstance(update, (AgentPlanUpdate, AgentPlanContentUpdate, AgentPlanRemovedUpdate)):
        kind = "plan"
        text = ""
    elif isinstance(update, UsageUpdate):
        kind = "usage"
        text = ""
    elif isinstance(update, CurrentModeUpdate):
        kind = "mode"
        text = ""
    elif isinstance(update, ConfigOptionUpdate):
        kind = "config"
        text = ""
    elif isinstance(update, SessionInfoUpdate):
        kind = "info"
        text = ""
    elif isinstance(update, SessionUpdateNotice):
        kind = "notice"
        title = getattr(update, "title", None)
        description = getattr(update, "description", None)
        text = " ".join(
            part for part in (title, description) if isinstance(part, str) and part
        )
    else:
        kind = "other"
        text = ""
        if hasattr(update, "content"):
            text = _content_text(update)

    if kind == "tool":
        payload = _tool_payload(update)
    elif kind == "usage":
        payload = {
            name: _dump(value)
            for name in ("used", "size", "cost")
            if (value := getattr(update, name, None)) is not None
        }
    elif kind == "message":
        payload = {}
        message_id = getattr(update, "message_id", None)
        if message_id is not None:
            payload["message_id"] = _dump(message_id)
    elif kind == "thought":
        payload = {}
        message_id = getattr(update, "message_id", None)
        if message_id is not None:
            payload["message_id"] = _dump(message_id)
    elif kind == "plan":
        payload = {
            name: _dump(value)
            for name in ("entries", "plan", "plan_id", "id")
            if (value := getattr(update, name, None)) is not None
        }
    elif kind == "mode":
        payload = {
            name: _dump(value)
            for name in ("current_mode_id",)
            if (value := getattr(update, name, None)) is not None
        }
    elif kind == "config":
        payload = {
            name: _dump(value)
            for name in ("config_options",)
            if (value := getattr(update, name, None)) is not None
        }
    elif kind == "info":
        payload = {
            name: _dump(value)
            for name in ("title", "updated_at")
            if (value := getattr(update, name, None)) is not None
        }
    elif kind == "notice":
        payload = {
            name: _dump(value)
            for name in ("severity", "title", "description")
            if (value := getattr(update, name, None)) is not None
        }
    else:
        payload = {"update": _dump(update)}

    return DshUpdateEvent(
        session_id=session_id, kind=kind, text=text, payload=payload
    )


class TurnAggregator:
    """Collect one prompt turn: text, thoughts, tool summaries and usage."""

    __slots__ = ("session_id", "_text", "_thoughts", "_tools", "usage")

    def __init__(self, session_id: str) -> None:
        self.session_id = session_id
        self._text: list[str] = []
        self._thoughts: list[str] = []
        self._tools: dict[str, DshToolCallSummary] = {}
        self.usage: dict[str, Any] | None = None

    def apply(self, event: DshUpdateEvent) -> None:
        if event.kind == "message":
            if event.text:
                self._text.append(event.text)
        elif event.kind == "thought":
            if event.text:
                self._thoughts.append(event.text)
        elif event.kind == "tool":
            self._merge_tool(event.payload)
        elif event.kind == "usage":
            self.usage = dict(event.payload)

    def _merge_tool(self, payload: dict[str, Any]) -> None:
        tool_call_id = str(payload.get("tool_call_id") or "")
        if not tool_call_id:
            return
        previous = self._tools.get(tool_call_id)

        def _pick(name: str) -> str | None:
            value = payload.get(name)
            if isinstance(value, str):
                return value
            return getattr(previous, name, None) if previous is not None else None

        self._tools[tool_call_id] = DshToolCallSummary(
            tool_call_id=tool_call_id,
            title=_pick("title"),
            kind=_pick("kind"),
            status=_pick("status"),
        )

    def result(
        self,
        stop_reason: str,
        *,
        usage: dict[str, Any] | None = None,
    ) -> DshPromptResult:
        return DshPromptResult(
            session_id=self.session_id,
            text="".join(self._text),
            thoughts="".join(self._thoughts),
            stop_reason=stop_reason,
            tool_calls=tuple(self._tools.values()),
            usage=usage if usage is not None else self.usage,
        )


class DshAcpClient:
    """``acp.Client`` implementation bound to one ACP connection."""

    def __init__(
        self,
        engine: cera.Engine,
        config: DshAcpConfig,
        adapter: DshAcpAdapter,
    ) -> None:
        self._engine = engine
        self._config = config
        self._adapter = adapter
        self._logger: logging.Logger = engine.get_logger("dsh_acp")
        self._conn: Any = None

    # -- acp.Client -----------------------------------------------------

    def on_connect(self, conn: Any) -> None:
        self._conn = conn

    async def session_update(
        self, session_id: str, update: Any, **kwargs: Any
    ) -> None:
        try:
            event = normalize_update(session_id, update)
        except Exception:
            self._logger.warning(
                "failed to normalize dsh session update", exc_info=True
            )
            return

        try:
            self._adapter.dispatch_update(session_id, event)
        except Exception:
            self._logger.warning(
                "dsh session update consumer failed", exc_info=True
            )

        if not self._config.publish_updates:
            return
        event_type = EVENT_BY_KIND.get(event.kind, _DEFAULT_UPDATE_EVENT)
        try:
            await self._engine.push_in(
                InEvent(type=event_type, source="dsh_acp", data=event)
            )
        except Exception:
            self._logger.warning(
                "failed to publish %s to the input bus", event_type, exc_info=True
            )

    async def request_permission(
        self,
        session_id: str,
        tool_call: ToolCallUpdate,
        options: list[PermissionOption],
        **kwargs: Any,
    ) -> RequestPermissionResponse:
        option_models = tuple(_coerce_option(option) for option in options)
        policy = self._config.permission_policy
        selected = await self._decide_permission(
            session_id, tool_call, option_models, policy
        )

        if selected is None:
            audit = DshPermissionAudit(
                session_id=session_id,
                tool_call_id=str(_field(tool_call, "tool_call_id", "")),
                title=_field(tool_call, "title"),
                policy=policy,
                outcome="cancelled",
                option_id=None,
            )
            await self._publish_audit(audit)
            return RequestPermissionResponse(
                outcome=DeniedOutcome(outcome="cancelled")
            )

        audit = DshPermissionAudit(
            session_id=session_id,
            tool_call_id=str(_field(tool_call, "tool_call_id", "")),
            title=_field(tool_call, "title"),
            policy=policy,
            outcome="selected",
            option_id=selected,
        )
        await self._publish_audit(audit)
        return RequestPermissionResponse(
            outcome=AllowedOutcome(outcome="selected", option_id=selected)
        )

    async def create_elicitation(
        self, message: str, mode: Any = None, **kwargs: Any
    ) -> DeclineElicitationResponse:
        self._logger.warning(
            "declining dsh elicitation request (message=%r, mode=%r)",
            message,
            mode,
        )
        return DeclineElicitationResponse(action="decline")

    # -- explicitly unimplemented optional client capabilities ----------

    async def read_text_file(
        self,
        session_id: str,
        path: str,
        line: int | None = None,
        limit: int | None = None,
        **kwargs: Any,
    ) -> Any:
        raise RequestError.method_not_found(CLIENT_METHODS["fs_read_text_file"])

    async def write_text_file(
        self, session_id: str, path: str, content: str, **kwargs: Any
    ) -> Any:
        raise RequestError.method_not_found(CLIENT_METHODS["fs_write_text_file"])

    async def create_terminal(
        self, session_id: str, command: str, **kwargs: Any
    ) -> Any:
        raise RequestError.method_not_found(CLIENT_METHODS["terminal_create"])

    async def terminal_output(
        self, session_id: str, terminal_id: str, **kwargs: Any
    ) -> Any:
        raise RequestError.method_not_found(CLIENT_METHODS["terminal_output"])

    async def release_terminal(
        self, session_id: str, terminal_id: str, **kwargs: Any
    ) -> Any:
        raise RequestError.method_not_found(CLIENT_METHODS["terminal_release"])

    async def wait_for_terminal_exit(
        self, session_id: str, terminal_id: str, **kwargs: Any
    ) -> Any:
        raise RequestError.method_not_found(
            CLIENT_METHODS["terminal_wait_for_exit"]
        )

    async def kill_terminal(
        self, session_id: str, terminal_id: str, **kwargs: Any
    ) -> Any:
        raise RequestError.method_not_found(CLIENT_METHODS["terminal_kill"])

    async def mcp_message(
        self,
        server_id: str,
        request_id: str,
        method: str,
        params: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        raise RequestError.method_not_found("mcp/message")

    async def complete_elicitation(
        self, elicitation_id: str, **kwargs: Any
    ) -> None:
        return None

    async def auth_status_update(
        self, state: str, accounts: list[Any] | None = None, **kwargs: Any
    ) -> None:
        return None

    async def ext_method(self, method: str, params: dict[str, Any]) -> Any:
        raise RequestError.method_not_found(f"_{method}")

    async def ext_notification(
        self, method: str, params: dict[str, Any]
    ) -> None:
        raise RequestError.method_not_found(f"_{method}")

    # -- permission decisioning -----------------------------------------

    async def _decide_permission(
        self,
        session_id: str,
        tool_call: ToolCallUpdate,
        options: tuple[DshPermissionOption, ...],
        policy: str,
    ) -> str | None:
        if policy == "delegate":
            return await self._delegate_permission(
                session_id, tool_call, options
            )
        return _select_option(options, policy)

    async def _delegate_permission(
        self,
        session_id: str,
        tool_call: ToolCallUpdate,
        options: tuple[DshPermissionOption, ...],
    ) -> str | None:
        context = DshPermissionRequestContext(
            session_id=session_id,
            tool_call_id=str(_field(tool_call, "tool_call_id", "")),
            title=_field(tool_call, "title"),
            kind=_enum_value(_field(tool_call, "kind")),
            raw_input=_field(tool_call, "raw_input"),
            options=options,
        )
        try:
            decision = await asyncio.wait_for(
                self._engine.require(self._config.permission_provider, context),
                timeout=self._config.permission_timeout,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._logger.warning(
                "dsh permission delegate %r failed (%s: %s); falling back to %r",
                self._config.permission_provider,
                type(exc).__name__,
                exc,
                self._config.permission_fallback,
            )
            return _select_option(options, self._config.permission_fallback)

        if decision is None:
            self._logger.warning(
                "dsh permission delegate %r returned None; falling back to %r",
                self._config.permission_provider,
                self._config.permission_fallback,
            )
            return _select_option(options, self._config.permission_fallback)

        if isinstance(decision, str):
            for option in options:
                if option.option_id == decision:
                    return option.option_id
            if decision in {"allow_once", "allow_always", "reject", "cancel"}:
                return _select_option(options, decision)

        self._logger.warning(
            "dsh permission delegate %r returned an invalid decision %r; "
            "falling back to %r",
            self._config.permission_provider,
            decision,
            self._config.permission_fallback,
        )
        return _select_option(options, self._config.permission_fallback)

    async def _publish_audit(self, audit: DshPermissionAudit) -> None:
        try:
            await self._engine.push_in(
                InEvent(
                    type="dsh.permission.handled",
                    source="dsh_acp",
                    data=audit,
                )
            )
        except Exception:
            self._logger.warning(
                "failed to publish dsh.permission.handled", exc_info=True
            )


def _field(obj: Any, name: str, default: Any = None) -> Any:
    """Read a snake_case field from an SDK model or a camelCase mapping."""

    if isinstance(obj, Mapping):
        if name in obj:
            return obj[name]
        head, *tail = name.split("_")
        camel = head + "".join(part.capitalize() for part in tail)
        return obj.get(camel, default)
    return getattr(obj, name, default)


def _enum_value(value: Any) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) else str(value)


def _coerce_option(option: Any) -> DshPermissionOption:
    if isinstance(option, DshPermissionOption):
        return option
    return DshPermissionOption(
        option_id=str(_field(option, "option_id", "")),
        name=str(_field(option, "name", "")),
        kind=str(_field(option, "kind", "")),
    )


def _pick(options: tuple[DshPermissionOption, ...], kinds: tuple[str, ...]) -> str | None:
    for kind in kinds:
        for option in options:
            if option.kind == kind:
                return option.option_id
    return None


def _select_option(
    options: tuple[DshPermissionOption, ...], policy: str
) -> str | None:
    """Apply one static permission policy to the available options."""

    if policy == "reject":
        return _pick(options, _REJECT_KINDS)
    if policy == "allow_once":
        return _pick(options, _ALLOW_ONCE_KINDS)
    if policy == "allow_always":
        return _pick(options, _ALLOW_ALWAYS_KINDS)
    if policy == "cancel":
        return None
    # Unknown policy values are rejected at load time; be conservative.
    return None
