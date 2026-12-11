"""Pure data models and helpers for the official QQ bot (``qq-botpy``) adapter.

This module intentionally contains **no** ``botpy`` import: it only describes
normalized group / C2C messages and the small amount of pure logic needed to
build replies.  Everything here is safe to import even when the optional
``qq-botpy`` dependency is not installed.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, fields, replace
from typing import Any, Literal

import cera

SceneType = Literal["group", "c2c"]

__all__ = [
    "SceneType",
    "QQAttachment",
    "QQInboundMessage",
    "QQOutboundMessage",
    "strip_leading_bot_mention",
    "normalize_group_message",
    "normalize_c2c_message",
    "coerce_outbound_message",
    "infer_msg_type",
    "build_reply_outbound",
    "build_reply_event",
]


@dataclass(slots=True, frozen=True)
class QQAttachment:
    """A normalized attachment carried by an inbound QQ message."""

    id: str | None = None
    url: str = ""
    content_type: str | None = None
    filename: str | None = None
    size: int | None = None
    width: int | None = None
    height: int | None = None


@dataclass(slots=True)
class QQInboundMessage:
    """Platform-neutral representation of a group or C2C inbound message."""

    scene: Literal["group", "c2c"]
    message_id: str
    content: str
    clean_text: str
    sender_id: str
    event_id: str | None = None
    group_openid: str | None = None
    user_openid: str | None = None
    attachments: tuple[QQAttachment, ...] = ()
    mentions: tuple[str, ...] = ()
    reply_to_message_id: str | None = None
    msg_seq: int | None = None
    timestamp: str | None = None


@dataclass(slots=True)
class QQOutboundMessage:
    """Platform-neutral outbound message routed to the QQ group / C2C API."""

    scene: Literal["group", "c2c"] | None = None
    group_openid: str | None = None
    user_openid: str | None = None
    content: str | None = None
    msg_type: int | None = None
    msg_id: str | None = None
    event_id: str | None = None
    msg_seq: int | None = None
    message_reference: dict[str, Any] | None = None
    markdown: dict[str, Any] | None = None
    keyboard: dict[str, Any] | None = None
    ark: dict[str, Any] | None = None
    embed: dict[str, Any] | None = None
    media: dict[str, Any] | None = None
    file_url: str | None = None
    file_type: int | None = None


_OUTBOUND_FIELDS = frozenset(field.name for field in fields(QQOutboundMessage))


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text else None


def _optional_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def strip_leading_bot_mention(content: str | None, bot_id: str | None = None) -> str:
    """Strip leading ``<@!...>`` mention tags and surrounding whitespace.

    When ``bot_id`` is provided only mentions of that bot are stripped,
    otherwise every leading mention tag is removed.  ``None`` content becomes
    an empty string.
    """

    if content is None:
        return ""

    text = str(content)
    bot = _optional_str(bot_id)
    if bot:
        while True:
            marker = f"<@!{bot}>"
            probe = text.lstrip()
            if not probe.startswith(marker):
                break
            text = probe[len(marker) :]
    else:
        while True:
            probe = text.lstrip()
            if not probe.startswith("<@"):
                break
            end = probe.find(">")
            if end < 0:
                break
            tag = probe[: end + 1]
            if not tag.startswith("<@!"):
                # Accept the rarely used ``<@id>`` form as well.
                if not (tag.startswith("<@") and len(tag) > 3):
                    break
            text = probe[end + 1 :]

    return text.strip()


def _normalize_attachments(msg: Any) -> tuple[QQAttachment, ...]:
    raw_items = getattr(msg, "attachments", None) or ()
    attachments: list[QQAttachment] = []
    for item in raw_items:
        attachments.append(
            QQAttachment(
                id=_optional_str(getattr(item, "id", None)),
                url=str(getattr(item, "url", None) or ""),
                content_type=_optional_str(getattr(item, "content_type", None)),
                filename=_optional_str(getattr(item, "filename", None)),
                size=_optional_int(getattr(item, "size", None)),
                width=_optional_int(getattr(item, "width", None)),
                height=_optional_int(getattr(item, "height", None)),
            )
        )
    return tuple(attachments)


def _normalize_mentions(msg: Any) -> tuple[str, ...]:
    raw_items = getattr(msg, "mentions", None) or ()
    mentions: list[str] = []
    for item in raw_items:
        value = None
        for attribute in ("member_openid", "user_openid", "id"):
            candidate = getattr(item, attribute, None)
            if candidate:
                value = candidate
                break
        if value is None and isinstance(item, Mapping):
            for attribute in ("member_openid", "user_openid", "id"):
                candidate = item.get(attribute)
                if candidate:
                    value = candidate
                    break
        text = _optional_str(value)
        if text is not None:
            mentions.append(text)
    return tuple(mentions)


def _normalize_common(
    msg: Any,
    *,
    scene: Literal["group", "c2c"],
    bot_id: str | None,
) -> dict[str, Any]:
    content = str(getattr(msg, "content", None) or "")
    reference = getattr(msg, "message_reference", None)
    return {
        "scene": scene,
        "message_id": str(getattr(msg, "id", None) or ""),
        "content": content,
        "clean_text": strip_leading_bot_mention(content, bot_id),
        "event_id": _optional_str(getattr(msg, "event_id", None)),
        "attachments": _normalize_attachments(msg),
        "mentions": _normalize_mentions(msg),
        "reply_to_message_id": _optional_str(
            getattr(reference, "message_id", None)
        ),
        "msg_seq": _optional_int(getattr(msg, "msg_seq", None)),
        "timestamp": _optional_str(getattr(msg, "timestamp", None)),
    }


def normalize_group_message(
    msg: Any, *, bot_id: str | None = None
) -> QQInboundMessage:
    """Normalize a ``botpy.message.GroupMessage`` (or any compatible object)."""

    author = getattr(msg, "author", None)
    data = _normalize_common(msg, scene="group", bot_id=bot_id)
    data.update(
        sender_id=str(getattr(author, "member_openid", None) or ""),
        group_openid=_optional_str(getattr(msg, "group_openid", None)),
        user_openid=None,
    )
    return QQInboundMessage(**data)


def normalize_c2c_message(
    msg: Any, *, bot_id: str | None = None
) -> QQInboundMessage:
    """Normalize a ``botpy.message.C2CMessage`` (or any compatible object)."""

    author = getattr(msg, "author", None)
    raw_uid = getattr(author, "user_openid", None)
    data = _normalize_common(msg, scene="c2c", bot_id=bot_id)
    data.update(
        sender_id=str(raw_uid or ""),
        group_openid=None,
        user_openid=str(raw_uid) if raw_uid else None,
    )
    return QQInboundMessage(**data)


def coerce_outbound_message(
    payload: QQOutboundMessage | Mapping[str, Any],
    *,
    default_scene: Literal["group", "c2c"] | None = None,
) -> QQOutboundMessage:
    """Coerce a dataclass or mapping payload into a :class:`QQOutboundMessage`."""

    if isinstance(payload, QQOutboundMessage):
        if payload.scene is None and default_scene is not None:
            return replace(payload, scene=default_scene)
        return payload

    if isinstance(payload, Mapping):
        data = dict(payload)
        unknown = [key for key in data if key not in _OUTBOUND_FIELDS]
        if unknown:
            raise ValueError(
                "unknown QQOutboundMessage field(s): "
                + ", ".join(repr(key) for key in unknown)
            )
        if data.get("scene") is None and default_scene is not None:
            data["scene"] = default_scene
        return QQOutboundMessage(**data)

    raise TypeError(
        "qq outbound payload must be a QQOutboundMessage or mapping, got "
        f"{type(payload).__name__}"
    )


def infer_msg_type(msg: QQOutboundMessage) -> int:
    """Infer the QQ ``msg_type`` from the outbound payload contents."""

    if msg.msg_type is not None:
        if isinstance(msg.msg_type, bool):
            raise ValueError(f"msg_type must be an integer, got {msg.msg_type!r}")
        return int(msg.msg_type)
    if msg.media is not None or bool(msg.file_url):
        return 7
    if msg.markdown is not None:
        return 2
    if msg.ark is not None:
        return 3
    if msg.embed is not None:
        return 4
    return 0


def build_reply_outbound(
    inbound: QQInboundMessage,
    *,
    content: str | None = None,
    **kwargs: Any,
) -> QQOutboundMessage:
    """Build a reply :class:`QQOutboundMessage` targeting the inbound source."""

    data: dict[str, Any] = {
        "scene": inbound.scene,
        "group_openid": inbound.group_openid if inbound.scene == "group" else None,
        "user_openid": (
            inbound.user_openid or inbound.sender_id
            if inbound.scene == "c2c"
            else None
        ),
        "msg_id": inbound.message_id or None,
        "event_id": inbound.event_id,
        "content": content,
    }
    data.update(kwargs)
    return QQOutboundMessage(**data)


def build_reply_event(
    inbound: QQInboundMessage,
    *,
    content: str | None = None,
    target: str | None = "qq_message_botpy",
    correlation_id: str | None = None,
    **kwargs: Any,
) -> cera.OutEvent[QQOutboundMessage]:
    """Build a ``qq.send.<scene>`` :class:`cera.OutEvent` replying to ``inbound``."""

    return cera.OutEvent(
        type=f"qq.send.{inbound.scene}",
        target=target,
        data=build_reply_outbound(inbound, content=content, **kwargs),
        correlation_id=correlation_id,
    )
