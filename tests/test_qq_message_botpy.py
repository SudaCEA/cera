"""Offline unit tests for ``cea/module/qq_message_botpy``.

Everything here runs without network access: the botpy gateway is exercised
through a fake ``aiohttp.ClientSession`` / WebSocket pair, and the REST API is
replaced with small in-memory fakes.
"""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
import sys
import textwrap
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import cera
from cera.engine import Engine
from cera.loader import load_profile_modules

from cea.module.qq_message_botpy import client as qqclient
from cea.module.qq_message_botpy import types as qqtypes

REPO_ROOT = Path(__file__).resolve().parents[1]
QQ_SRC = REPO_ROOT / "cea" / "module" / "qq_message_botpy"


# ---------------------------------------------------------------------------
# Small fakes
# ---------------------------------------------------------------------------


class FakeEngine:
    def __init__(self, cfg: dict[str, Any] | None = None) -> None:
        self.cfg = cfg or {}
        self.pushed: list[Any] = []
        self._qq_botpy_adapter: Any = None

    def module_config(self, name: str) -> dict[str, Any]:
        return self.cfg

    def get_logger(self, name: str) -> logging.Logger:
        return logging.getLogger(f"cera.{name}")

    async def push_in(self, ev: Any) -> None:
        self.pushed.append(ev)


class FakeHTTP:
    def __init__(self, *, closed: bool = False) -> None:
        self.closed = closed
        self._session: Any = None

    async def close(self) -> None:
        self.closed = True


class FakeAPI:
    def __init__(self) -> None:
        self.group_messages: list[dict[str, Any]] = []
        self.c2c_messages: list[dict[str, Any]] = []
        self.group_files: list[dict[str, Any]] = []
        self.c2c_files: list[dict[str, Any]] = []
        self.group_result: Any = {"id": "sent-group"}
        self.c2c_result: Any = {"id": "sent-c2c"}
        self.group_upload_result: Any = {"file_uuid": "group-file"}
        self.c2c_upload_result: Any = {"file_uuid": "c2c-file"}

    async def post_group_message(self, **kwargs: Any) -> Any:
        self.group_messages.append(kwargs)
        return self.group_result

    async def post_c2c_message(self, **kwargs: Any) -> Any:
        self.c2c_messages.append(kwargs)
        return self.c2c_result

    async def post_group_file(self, **kwargs: Any) -> Any:
        self.group_files.append(kwargs)
        return self.group_upload_result

    async def post_c2c_file(self, **kwargs: Any) -> Any:
        self.c2c_files.append(kwargs)
        return self.c2c_upload_result


def make_adapter(
    *,
    cfg: qqclient.BotpyAdapterConfig | None = None,
    api: FakeAPI | None = None,
    http: FakeHTTP | None = None,
) -> tuple[qqclient.BotpyGatewayAdapter, FakeAPI, FakeHTTP]:
    engine = FakeEngine()
    adapter = qqclient.BotpyGatewayAdapter(
        engine, cfg or qqclient.BotpyAdapterConfig(appid="app", secret="secret")
    )
    fake_api = api or FakeAPI()
    fake_http = http or FakeHTTP()
    adapter.attach_client(SimpleNamespace(api=fake_api, http=fake_http))
    return adapter, fake_api, fake_http


def out_event(
    event_type: str,
    data: Any,
    *,
    target: str | None = "qq_message_botpy",
) -> cera.OutEvent[Any]:
    return cera.OutEvent(type=event_type, target=target, data=data)


# ---------------------------------------------------------------------------
# Module registration / real `cea` profile compatibility
# ---------------------------------------------------------------------------


def test_module_registers_events_and_resources() -> None:
    registry = load_profile_modules(REPO_ROOT / "cea", {})

    for event in (
        "qq.message.group",
        "qq.message.c2c",
        "qq.send.group",
        "qq.send.c2c",
    ):
        assert event in registry.events.codes

    for resource_id in (
        "startup:startup_botpy@qq_message_botpy",
        "input:run_botpy_gateway@qq_message_botpy",
        "output:send_qq_message@qq_message_botpy",
        "shutdown:shutdown_botpy@qq_message_botpy",
    ):
        assert resource_id in registry.resource_ids

    # The QQ adapter itself contributes no point-to-point endpoints; other
    # profile modules (e.g. dsh_acp) may register their own.
    assert all(
        entry.module != "qq_message_botpy"
        for entry in registry.providers.values()
    )
    assert all(
        entry.module != "qq_message_botpy"
        for entry in registry.hosts.values()
    )


def test_package_import_is_safe_outside_load_context() -> None:
    # Importing the package directly must not attempt registrations.
    import cea.module.qq_message_botpy as package

    assert package.QQInboundMessage is qqtypes.QQInboundMessage
    assert callable(package.build_reply_event)


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("content", "bot_id", "expected"),
    [
        (None, None, ""),
        ("<@!bot_123>  /ping ", "bot_123", "/ping"),
        ("<@!bot_123><@!bot_123> /ping", "bot_123", "/ping"),
        ("   <@!bot_123> /ping", "bot_123", "/ping"),
        ("  hello world  ", None, "hello world"),
        ("<@!other> <@!bot_123> /x", "bot_123", "<@!other> <@!bot_123> /x"),
        ("<@!other> <@!second> /x", None, "/x"),
        ("", None, ""),
    ],
)
def test_strip_leading_bot_mention(content, bot_id, expected) -> None:
    assert qqtypes.strip_leading_bot_mention(content, bot_id) == expected


def test_coerce_outbound_message_dataclass_and_default_scene() -> None:
    original = qqtypes.QQOutboundMessage(group_openid="g", content="hi")
    coerced = qqtypes.coerce_outbound_message(original, default_scene="group")
    assert coerced is not original
    assert coerced.scene == "group"
    assert original.scene is None

    explicit = qqtypes.QQOutboundMessage(scene="c2c", user_openid="u")
    assert qqtypes.coerce_outbound_message(explicit, default_scene="group") is explicit


def test_coerce_outbound_message_mapping_validation() -> None:
    msg = qqtypes.coerce_outbound_message({"content": "hi"}, default_scene="c2c")
    assert isinstance(msg, qqtypes.QQOutboundMessage)
    assert msg.scene == "c2c"
    assert msg.content == "hi"

    with pytest.raises(ValueError, match="unknown"):
        qqtypes.coerce_outbound_message({"content": "hi", "bogus": 1})
    with pytest.raises(TypeError):
        qqtypes.coerce_outbound_message("not-a-message")  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        (qqtypes.QQOutboundMessage(content="hi"), 0),
        (qqtypes.QQOutboundMessage(markdown={"content": "x"}), 2),
        (qqtypes.QQOutboundMessage(ark={"template_id": 1}), 3),
        (qqtypes.QQOutboundMessage(embed={"title": "x"}), 4),
        (qqtypes.QQOutboundMessage(media={"file_uuid": "x"}), 7),
        (qqtypes.QQOutboundMessage(file_url="https://x"), 7),
        (qqtypes.QQOutboundMessage(file_url="", content="hi"), 0),
        (qqtypes.QQOutboundMessage(msg_type=1, content="hi"), 1),
        (qqtypes.QQOutboundMessage(msg_type="5", content="hi"), 5),
    ],
)
def test_infer_msg_type(message, expected) -> None:
    assert qqtypes.infer_msg_type(message) == expected


def test_infer_msg_type_rejects_bool() -> None:
    with pytest.raises(ValueError, match="msg_type"):
        qqtypes.infer_msg_type(qqtypes.QQOutboundMessage(msg_type=True))  # type: ignore[arg-type]


def test_msg_seq_tracker_increments_and_evicts_lru() -> None:
    tracker = qqclient.MsgSeqTracker(maxsize=2)
    assert tracker.next_seq("a") == 1
    assert tracker.next_seq("a") == 2
    assert tracker.next_seq("b") == 1
    # Touch "a" so "b" becomes the least recently used key.
    assert tracker.next_seq("a") == 3
    assert tracker.next_seq("c") == 1
    assert tracker.next_seq("a") == 4  # recently used -> survives
    assert tracker.next_seq("b") == 1  # evicted -> restarts at 1


def test_msg_seq_tracker_rejects_invalid_maxsize() -> None:
    for value in (0, -1, True, "x"):
        with pytest.raises(ValueError):
            qqclient.MsgSeqTracker(maxsize=value)  # type: ignore[arg-type]


def test_build_reply_outbound_group_and_c2c() -> None:
    group = qqtypes.QQInboundMessage(
        scene="group",
        message_id="m1",
        content="x",
        clean_text="x",
        sender_id="member",
        event_id="evt",
        group_openid="group-1",
    )
    group_out = qqtypes.build_reply_outbound(group, content="pong")
    assert group_out.scene == "group"
    assert group_out.group_openid == "group-1"
    assert group_out.user_openid is None
    assert group_out.msg_id == "m1"
    assert group_out.event_id == "evt"
    assert group_out.content == "pong"

    c2c = qqtypes.QQInboundMessage(
        scene="c2c",
        message_id="m2",
        content="x",
        clean_text="x",
        sender_id="user-1",
        user_openid=None,
    )
    c2c_out = qqtypes.build_reply_outbound(c2c, content="pong")
    assert c2c_out.scene == "c2c"
    assert c2c_out.group_openid is None
    assert c2c_out.user_openid == "user-1"  # falls back to sender_id

    event = qqtypes.build_reply_event(group, content="hi", correlation_id="corr")
    assert event.type == "qq.send.group"
    assert event.target == "qq_message_botpy"
    assert event.correlation_id == "corr"
    assert isinstance(event.data, qqtypes.QQOutboundMessage)
    assert event.data.content == "hi"


# ---------------------------------------------------------------------------
# Inbound normalization using real botpy message classes
# ---------------------------------------------------------------------------


def _botpy():
    return pytest.importorskip("botpy")


def _group_message_content() -> dict[str, Any]:
    return {
        "id": "msg-g-1",
        "content": "<@!bot_123>  /ping ",
        "author": {"member_openid": "member-1"},
        "group_openid": "group-1",
        "attachments": [
            {
                "id": "att-1",
                "url": "https://example.invalid/a.png",
                "content_type": "image/png",
                "filename": "a.png",
                "size": "2048",
                "width": "640",
                "height": 480,
            }
        ],
        "mentions": [
            {"member_openid": "mention-1"},
            {"member_openid": "mention-2"},
        ],
        "message_reference": {"message_id": "ref-1"},
        "msg_seq": 4,
        "timestamp": "2026-12-11T00:00:00Z",
    }


def _c2c_message_content() -> dict[str, Any]:
    return {
        "id": "msg-c-1",
        "content": "<@!bot_123> /help",
        "author": {"user_openid": "user-1"},
        "attachments": [
            {
                "id": "att-2",
                "url": "https://example.invalid/b.mp4",
                "content_type": "video/mp4",
                "filename": "b.mp4",
                "size": "bad-size",
                "width": None,
                "height": "720",
            }
        ],
        "mentions": [{"user_openid": "mention-3"}],
        "message_reference": {"message_id": "ref-2"},
        "msg_seq": 2,
        "timestamp": "2026-12-11T01:02:03Z",
    }


def test_normalize_group_message_real_botpy_object() -> None:
    botpy = _botpy()
    raw = botpy.message.GroupMessage(
        None, "evt-group", _group_message_content()
    )

    inbound = qqtypes.normalize_group_message(raw, bot_id="bot_123")

    assert inbound.scene == "group"
    assert inbound.message_id == "msg-g-1"
    assert inbound.event_id == "evt-group"
    assert inbound.content == "<@!bot_123>  /ping "
    assert inbound.clean_text == "/ping"
    assert inbound.sender_id == "member-1"
    assert inbound.group_openid == "group-1"
    assert inbound.user_openid is None
    assert inbound.reply_to_message_id == "ref-1"
    assert inbound.msg_seq == 4
    assert inbound.timestamp == "2026-12-11T00:00:00Z"
    assert inbound.mentions == ("mention-1", "mention-2")
    assert len(inbound.attachments) == 1
    attachment = inbound.attachments[0]
    assert attachment.id == "att-1"
    assert attachment.url == "https://example.invalid/a.png"
    assert attachment.content_type == "image/png"
    assert attachment.filename == "a.png"
    assert attachment.size == 2048
    assert attachment.width == 640
    assert attachment.height == 480


def test_normalize_c2c_message_real_botpy_object() -> None:
    botpy = _botpy()
    raw = botpy.message.C2CMessage(None, "evt-c2c", _c2c_message_content())

    inbound = qqtypes.normalize_c2c_message(raw, bot_id="bot_123")

    assert inbound.scene == "c2c"
    assert inbound.message_id == "msg-c-1"
    assert inbound.event_id == "evt-c2c"
    assert inbound.clean_text == "/help"
    assert inbound.sender_id == "user-1"
    assert inbound.group_openid is None
    assert inbound.user_openid == "user-1"
    assert inbound.reply_to_message_id == "ref-2"
    assert inbound.msg_seq == 2
    assert inbound.mentions == ("mention-3",)
    assert inbound.attachments[0].size is None
    assert inbound.attachments[0].width is None
    assert inbound.attachments[0].height == 720


async def test_controlled_client_pushes_normalized_events_with_raw_object() -> None:
    botpy = _botpy()
    engine = FakeEngine()
    adapter = qqclient.BotpyGatewayAdapter(
        engine, qqclient.BotpyAdapterConfig(appid="app", secret="secret")
    )
    client = adapter.prepare()
    client._connection = SimpleNamespace(
        state=SimpleNamespace(robot=SimpleNamespace(id="bot_123"))
    )

    group_raw = botpy.message.GroupMessage(None, "evt-g", _group_message_content())
    c2c_raw = botpy.message.C2CMessage(None, "evt-c", _c2c_message_content())

    await client.on_group_at_message_create(group_raw)
    await client.on_c2c_message_create(c2c_raw)

    assert [ev.type for ev in engine.pushed] == [
        "qq.message.group",
        "qq.message.c2c",
    ]
    assert all(ev.source == "qq_message_botpy" for ev in engine.pushed)
    assert engine.pushed[0].raw is group_raw
    assert engine.pushed[1].raw is c2c_raw
    assert engine.pushed[0].data.clean_text == "/ping"
    assert engine.pushed[1].data.user_openid == "user-1"

    await client.close()


async def test_bus_in_out_reply_round_trip(tmp_path: Path) -> None:
    botpy = _botpy()
    profile = _write_profile(
        tmp_path,
        extra_modules={
            "business": """
                import cera
                import sys


                async def reply(engine, ev):
                    package_name = type(ev.data).__module__.rsplit(".", 1)[0]
                    package = sys.modules[package_name]
                    await engine.push_out(
                        package.build_reply_event(ev.data, content="pong")
                    )


                cera.add_handler("qq.message.group", reply)
            """
        },
        module_config="qq_message_botpy: {}",
    )

    engine = Engine(profile)
    run_task = asyncio.create_task(engine.run())
    await _wait_for_adapter(engine)

    adapter = engine._qq_botpy_adapter
    fake_api = FakeAPI()
    fake_http = FakeHTTP()
    adapter.attach_client(SimpleNamespace(api=fake_api, http=fake_http))
    adapter.skipped = False

    package = _loaded_qq_package(profile)
    raw = botpy.message.GroupMessage(None, "evt-g", _group_message_content())
    inbound = package.normalize_group_message(raw, bot_id="bot_123")

    await engine.push_in(
        cera.InEvent(
            type="qq.message.group",
            source="qq_message_botpy",
            data=inbound,
            raw=raw,
        )
    )

    for _ in range(300):
        if fake_api.group_messages:
            break
        await asyncio.sleep(0.01)

    await engine.stop()
    await asyncio.wait_for(run_task, 5)

    assert len(fake_api.group_messages) == 1
    sent = fake_api.group_messages[0]
    assert sent["group_openid"] == "group-1"
    assert sent["content"] == "pong"
    assert sent["msg_id"] == "msg-g-1"
    assert sent["msg_type"] == 0
    assert sent["msg_seq"] == 1


# ---------------------------------------------------------------------------
# Outbound routing, msg_type inference, and two-step media upload
# ---------------------------------------------------------------------------


async def test_outbound_text_group_and_c2c() -> None:
    adapter, api, _http = make_adapter()

    result = await adapter.handle_outbound(
        out_event(
            "qq.send.group",
            {"scene": "group", "group_openid": "g1", "content": "hello", "msg_id": "m1"},
        )
    )
    assert result == {"id": "sent-group"}
    sent = api.group_messages[-1]
    assert sent["group_openid"] == "g1"
    assert sent["content"] == "hello"
    assert sent["msg_type"] == 0
    assert sent["msg_id"] == "m1"
    assert sent["msg_seq"] == 1

    await adapter.handle_outbound(
        out_event(
            "qq.send.c2c",
            qqtypes.QQOutboundMessage(
                scene="c2c", user_openid="u1", content="hey"
            ),
        )
    )
    sent_c2c = api.c2c_messages[-1]
    assert sent_c2c["openid"] == "u1"
    assert sent_c2c["content"] == "hey"
    assert sent_c2c["msg_type"] == 0
    assert sent_c2c["msg_seq"] == 1


async def test_outbound_markdown_keyboard_ark_embed_and_explicit_type() -> None:
    adapter, api, _http = make_adapter()

    await adapter.handle_outbound(
        out_event(
            "qq.send.group",
            {
                "group_openid": "g1",
                "markdown": {"content": "md"},
                "keyboard": {"content": "kb"},
                "msg_id": "m1",
            },
        )
    )
    sent = api.group_messages[-1]
    assert sent["msg_type"] == 2
    assert sent["markdown"] == {"content": "md"}
    assert sent["keyboard"] == {"content": "kb"}

    await adapter.handle_outbound(
        out_event("qq.send.group", {"group_openid": "g1", "ark": {"k": 1}})
    )
    assert api.group_messages[-1]["msg_type"] == 3

    await adapter.handle_outbound(
        out_event("qq.send.group", {"group_openid": "g1", "embed": {"title": "e"}})
    )
    assert api.group_messages[-1]["msg_type"] == 4

    await adapter.handle_outbound(
        out_event(
            "qq.send.group",
            {"group_openid": "g1", "msg_type": 1, "content": "mixed"},
        )
    )
    assert api.group_messages[-1]["msg_type"] == 1

    await adapter.handle_outbound(
        out_event(
            "qq.send.group",
            {"group_openid": "g1", "media": {"file_uuid": "existing"}},
        )
    )
    assert api.group_messages[-1]["msg_type"] == 7
    assert api.group_messages[-1]["media"] == {"file_uuid": "existing"}
    assert api.group_files == []


@pytest.mark.parametrize("file_type", [1, 2, 3])
async def test_group_two_step_media_upload(file_type: int) -> None:
    adapter, api, _http = make_adapter()
    api.group_upload_result = {"file_uuid": f"uploaded-{file_type}"}

    await adapter.handle_outbound(
        out_event(
            "qq.send.group",
            {
                "group_openid": "g1",
                "file_url": "https://example.invalid/media",
                "file_type": file_type,
                "content": "caption",
                "msg_id": "m1",
            },
        )
    )

    assert api.group_files == [
        {
            "group_openid": "g1",
            "file_type": file_type,
            "url": "https://example.invalid/media",
            "srv_send_msg": False,
        }
    ]
    sent = api.group_messages[-1]
    assert sent["msg_type"] == 7
    assert sent["media"] == {"file_uuid": f"uploaded-{file_type}"}
    assert sent["content"] == "caption"


@pytest.mark.parametrize("file_type", [1, 2, 3])
async def test_c2c_two_step_media_upload(file_type: int) -> None:
    adapter, api, _http = make_adapter()
    api.c2c_upload_result = {"file_uuid": f"c2c-{file_type}"}

    await adapter.handle_outbound(
        out_event(
            "qq.send.c2c",
            {
                "user_openid": "u1",
                "file_url": "https://example.invalid/media",
                "file_type": file_type,
            },
        )
    )

    assert api.c2c_files == [
        {
            "openid": "u1",
            "file_type": file_type,
            "url": "https://example.invalid/media",
            "srv_send_msg": False,
        }
    ]
    assert api.c2c_messages[-1]["msg_type"] == 7
    assert api.c2c_messages[-1]["media"] == {"file_uuid": f"c2c-{file_type}"}


async def test_media_upload_failure_does_not_consume_msg_seq(caplog) -> None:
    adapter, api, _http = make_adapter()
    api.group_upload_result = None

    with caplog.at_level(logging.ERROR, logger="cera.qq_message_botpy"):
        await adapter.handle_outbound(
            out_event(
                "qq.send.group",
                {
                    "group_openid": "g1",
                    "file_url": "https://example.invalid/a.png",
                    "file_type": 1,
                    "msg_id": "m1",
                },
            )
        )

    assert api.group_messages == []
    assert "returned None" in caplog.text

    # The failed upload must not have advanced the sequence counter.
    api.group_upload_result = {"file_uuid": "ok"}
    await adapter.handle_outbound(
        out_event(
            "qq.send.group",
            {
                "group_openid": "g1",
                "file_url": "https://example.invalid/a.png",
                "file_type": 1,
                "msg_id": "m1",
            },
        )
    )
    assert api.group_messages[-1]["msg_seq"] == 1


async def test_invalid_file_type_msg_type_and_msg_seq_are_rejected(caplog) -> None:
    adapter, api, _http = make_adapter()

    with caplog.at_level(logging.ERROR, logger="cera.qq_message_botpy"):
        for bad_payload in (
            {
                "group_openid": "g1",
                "file_url": "https://example.invalid/file",
                "file_type": 4,
            },
            {
                "group_openid": "g1",
                "file_url": "https://example.invalid/file",
                "file_type": True,
            },
            {
                "group_openid": "g1",
                "content": "hi",
                "msg_type": True,
            },
            {
                "group_openid": "g1",
                "content": "hi",
                "msg_type": "not-an-int",
            },
            {
                "group_openid": "g1",
                "content": "hi",
                "msg_seq": True,
            },
            {
                "group_openid": "g1",
                "content": "hi",
                "msg_seq": 0,
            },
            {
                "group_openid": "g1",
                "content": "hi",
                "msg_seq": "bad-seq",
            },
        ):
            assert (
                await adapter.handle_outbound(
                    out_event("qq.send.group", bad_payload)
                )
                is None
            )

    assert api.group_files == []
    assert api.group_messages == []
    assert sum(1 for r in caplog.records if r.levelno == logging.ERROR) == 7


async def test_empty_file_url_sends_text_instead_of_empty_media() -> None:
    adapter, api, _http = make_adapter()
    result = await adapter.handle_outbound(
        out_event(
            "qq.send.group",
            {"group_openid": "g1", "content": "plain", "file_url": ""},
        )
    )
    assert result == {"id": "sent-group"}
    assert api.group_files == []
    assert api.group_messages[-1]["msg_type"] == 0
    assert api.group_messages[-1]["media"] is None


def test_normalize_group_empty_group_openid_becomes_none() -> None:
    msg = SimpleNamespace(
        id="m1",
        content="hi",
        author=SimpleNamespace(member_openid="mem1"),
        group_openid="",
    )
    inbound = qqtypes.normalize_group_message(msg)
    assert inbound.group_openid is None


async def test_outbound_send_none_logs_structured_error(caplog) -> None:
    adapter, api, _http = make_adapter()
    api.group_result = None

    with caplog.at_level(logging.ERROR, logger="cera.qq_message_botpy"):
        result = await adapter.handle_outbound(
            out_event(
                "qq.send.group",
                {"group_openid": "g1", "content": "hi", "msg_id": "m1"},
            )
        )

    assert result is None
    assert "returned None" in caplog.text
    assert "g1" in caplog.text
    assert "m1" in caplog.text


async def test_outbound_rejects_invalid_payload_and_scene_mismatch(caplog) -> None:
    adapter, api, _http = make_adapter()

    with caplog.at_level(logging.ERROR, logger="cera.qq_message_botpy"):
        await adapter.handle_outbound(
            out_event("qq.send.group", {"group_openid": "g1", "unknown": 1})
        )
        await adapter.handle_outbound(
            out_event(
                "qq.send.group",
                {"scene": "c2c", "user_openid": "u1", "content": "x"},
            )
        )
        await adapter.handle_outbound(
            out_event("qq.send.group", {"scene": "group", "content": "no group"})
        )
        await adapter.handle_outbound(
            out_event("qq.send.c2c", {"scene": "c2c", "content": "no user"})
        )
        await adapter.handle_outbound(
            out_event("qq.send.group", "not-a-payload")
        )

    assert api.group_messages == []
    assert api.c2c_messages == []
    assert caplog.text.count("ERROR") >= 4


async def test_target_filtering(caplog) -> None:
    adapter, api, _http = make_adapter()

    # Unrelated broadcast on target=None: silently ignored.
    with caplog.at_level(logging.WARNING, logger="cera.qq_message_botpy"):
        await adapter.handle_outbound(
            cera.OutEvent(type="console.print", target=None, data="hi")
        )
    assert not [
        record
        for record in caplog.records
        if record.name.startswith("cera.qq_message_botpy")
        and record.levelno >= logging.WARNING
    ]

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="cera.qq_message_botpy"):
        await adapter.handle_outbound(
            cera.OutEvent(
                type="console.print", target="qq_message_botpy", data="hi"
            )
        )
    assert any(
        record.levelno == logging.WARNING
        and record.name.startswith("cera.qq_message_botpy")
        for record in caplog.records
    )

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="cera.qq_message_botpy"):
        await adapter.handle_outbound(
            cera.OutEvent(type="qq.send.group", target="other-module", data={})
        )
    assert not [
        record
        for record in caplog.records
        if record.name.startswith("cera.qq_message_botpy")
        and record.levelno >= logging.WARNING
    ]
    assert api.group_messages == []


async def test_outbound_warns_when_gateway_not_ready(caplog) -> None:
    adapter, _api, http = make_adapter()
    adapter.skipped = True
    adapter.skip_reason = "missing credentials"

    with caplog.at_level(logging.WARNING, logger="cera.qq_message_botpy"):
        await adapter.handle_outbound(
            out_event("qq.send.group", {"group_openid": "g1", "content": "x"})
        )

    assert any(
        record.levelno == logging.WARNING
        and record.name.startswith("cera.qq_message_botpy")
        for record in caplog.records
    )

    adapter.skipped = False
    http.closed = True
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="cera.qq_message_botpy"):
        await adapter.handle_outbound(
            out_event("qq.send.group", {"group_openid": "g1", "content": "x"})
        )
    assert any(
        record.levelno == logging.WARNING
        and record.name.startswith("cera.qq_message_botpy")
        for record in caplog.records
    )


# ---------------------------------------------------------------------------
# Configuration, credential fallback, skip / fail-fast, missing dependency
# ---------------------------------------------------------------------------


def test_config_defaults_and_env_fallback() -> None:
    cfg = qqclient.BotpyAdapterConfig.from_mapping({}, env={})
    assert cfg.appid == ""
    assert cfg.secret == ""
    assert cfg.on_missing_credentials == "skip"
    assert cfg.is_sandbox is False
    assert cfg.timeout == 10
    assert cfg.has_credentials is False

    env = {
        "CEA_QQ_BOTPY_APPID": " env-app ",
        "CEA_QQ_BOTPY_SECRET": " env-secret ",
    }
    cfg = qqclient.BotpyAdapterConfig.from_mapping({}, env=env)
    assert (cfg.appid, cfg.secret) == ("env-app", "env-secret")

    cfg = qqclient.BotpyAdapterConfig.from_mapping(
        {"appid": "cfg-app", "secret": "cfg-secret"}, env=env
    )
    assert (cfg.appid, cfg.secret) == ("cfg-app", "cfg-secret")


@pytest.mark.parametrize(
    "mapping",
    [
        {"on_missing_credentials": "ignore"},
        {"on_missing_credentials": 1},
        {"is_sandbox": "yes"},
        {"is_sandbox": 1},
        {"timeout": 0},
        {"timeout": -1},
        {"timeout": True},
        {"timeout": "abc"},
    ],
)
def test_config_rejects_invalid_values(mapping: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        qqclient.BotpyAdapterConfig.from_mapping(mapping, env={})


def test_config_accepts_boolean_strings_and_timeout_strings() -> None:
    cfg = qqclient.BotpyAdapterConfig.from_mapping(
        {"is_sandbox": "true", "timeout": "15"}, env={}
    )
    assert cfg.is_sandbox is True
    assert cfg.timeout == 15


async def test_startup_skip_without_credentials_logs_warning(caplog) -> None:
    engine = FakeEngine({})
    from cea.module.qq_message_botpy import startup_botpy

    with caplog.at_level(logging.WARNING, logger="cera.qq_message_botpy"):
        await startup_botpy(engine)  # type: ignore[arg-type]

    adapter = engine._qq_botpy_adapter
    assert adapter is not None
    assert adapter.skipped is True
    assert "gateway will be skipped" in caplog.text


async def test_startup_missing_credentials_error_mode_fails_fast() -> None:
    from cea.module.qq_message_botpy import startup_botpy

    engine = FakeEngine({"on_missing_credentials": "error"})
    with pytest.raises(RuntimeError, match="appid/secret"):
        await startup_botpy(engine)  # type: ignore[arg-type]
    assert engine._qq_botpy_adapter is None


async def test_skipped_output_safely_warns(caplog) -> None:
    from cea.module.qq_message_botpy import send_qq_message, startup_botpy

    engine = FakeEngine({})
    await startup_botpy(engine)  # type: ignore[arg-type]

    with caplog.at_level(logging.WARNING, logger="cera.qq_message_botpy"):
        await send_qq_message(
            engine,  # type: ignore[arg-type]
            out_event("qq.send.group", {"group_openid": "g1", "content": "x"}),
        )

    assert any(
        record.levelno == logging.WARNING
        and record.name.startswith("cera.qq_message_botpy")
        for record in caplog.records
    )


async def test_missing_botpy_still_skips_without_credentials(monkeypatch) -> None:
    from cea.module.qq_message_botpy import startup_botpy

    monkeypatch.setitem(sys.modules, "botpy", None)
    engine = FakeEngine({})
    await startup_botpy(engine)  # type: ignore[arg-type]
    assert engine._qq_botpy_adapter.skipped is True


async def test_configured_credentials_without_botpy_gives_install_hint(
    monkeypatch,
) -> None:
    from cea.module.qq_message_botpy import startup_botpy

    monkeypatch.setitem(sys.modules, "botpy", None)
    monkeypatch.setattr(qqclient, "_MANAGED_CLASSES", {})

    engine = FakeEngine({"appid": "app", "secret": "secret"})
    with pytest.raises(RuntimeError, match=r"pip install -e '\.\[qq-botpy\]'"):
        await startup_botpy(engine)  # type: ignore[arg-type]
    assert engine._qq_botpy_adapter is None


async def test_startup_with_credentials_prepares_client() -> None:
    pytest.importorskip("botpy")
    from cea.module.qq_message_botpy import startup_botpy

    engine = FakeEngine({"appid": "app", "secret": "secret"})
    await startup_botpy(engine)  # type: ignore[arg-type]

    adapter = engine._qq_botpy_adapter
    assert adapter is not None
    assert adapter.skipped is False
    assert adapter.client is not None
    assert adapter.api is not None
    assert adapter.http is not None

    await adapter.close()
    await qqclient.BotpyGatewayAdapter.close(adapter)  # idempotent


# ---------------------------------------------------------------------------
# Fake aiohttp plumbing for the real ControlledBotpyClient
# ---------------------------------------------------------------------------


class FakeWSMessage:
    def __init__(
        self,
        msg_type: Any,
        data: Any = None,
        extra: Any = None,
        close_code: int | None = None,
    ) -> None:
        self.type = msg_type
        self.data = data
        self.extra = extra
        self.close_code = close_code


class FakeWS:
    def __init__(self) -> None:
        self.queue: asyncio.Queue[FakeWSMessage] = asyncio.Queue()
        self.sent: list[str] = []
        self.closed = False
        self.close_code: int | None = None

    def push(self, payload: dict[str, Any]) -> None:
        self.queue.put_nowait(
            FakeWSMessage(_aiohttp().WSMsgType.TEXT, json.dumps(payload))
        )

    async def receive(self) -> FakeWSMessage:
        return await self.queue.get()

    async def send_str(self, data: str) -> None:
        self.sent.append(data)

    def exception(self) -> None:
        return None

    async def close(self) -> None:
        if not self.closed:
            self.closed = True
            self.close_code = 1000
            self.queue.put_nowait(
                FakeWSMessage(_aiohttp().WSMsgType.CLOSE, "", None, 1000)
            )


class FakeConnector:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        pass


class _RequestContext:
    def __init__(self, response: "FakeResponse") -> None:
        self._response = response

    async def __aenter__(self) -> "FakeResponse":
        return self._response

    async def __aexit__(self, *exc: Any) -> bool:
        return False


class FakeResponse:
    def __init__(self, payload: Any, url: str) -> None:
        self.payload = payload
        self.status = 200
        self.headers = {"content-type": "application/json"}
        self.request_info = SimpleNamespace(url=url)

    async def json(self) -> Any:
        return self.payload

    async def text(self) -> str:
        return json.dumps(self.payload)


class FakeClientSession:
    ws_instance: FakeWS | None = None

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._closed = False
        self.events: list[str] = []

    @property
    def closed(self) -> bool:
        return self._closed

    async def __aenter__(self) -> "FakeClientSession":
        return self

    async def __aexit__(self, *exc: Any) -> bool:
        await self.close()
        return False

    async def close(self) -> None:
        if not self._closed:
            self._closed = True
            self.events.append("close")

    def request(self, method: str, url: str, **kwargs: Any) -> _RequestContext:
        self.events.append(f"request:{url}")
        return _RequestContext(FakeResponse(_payload_for_url(url), url))

    def ws_connect(self, url: str) -> _WSContext:
        assert FakeClientSession.ws_instance is not None
        return _WSContext(FakeClientSession.ws_instance)


class _WSContext:
    def __init__(self, ws: FakeWS) -> None:
        self._ws = ws

    async def __aenter__(self) -> FakeWS:
        return self._ws

    async def __aexit__(self, *exc: Any) -> bool:
        if not self._ws.closed:
            await self._ws.close()
        return False


def _aiohttp():
    import aiohttp

    return aiohttp


def _payload_for_url(url: str) -> Any:
    if "/gateway/bot" in url:
        return {
            "url": "wss://fake.invalid/gateway",
            "shards": 1,
            "session_start_limit": {"max_concurrency": 1, "remaining": 10},
        }
    if "/users/@me" in url:
        return {"id": "123456", "username": "fake-bot"}
    if "/files" in url:
        return {"file_uuid": "uploaded", "file_info": "info", "ttl": 0}
    if "/messages" in url:
        return {"id": "sent-message"}
    return {}


def install_fake_aiohttp(monkeypatch, ws: FakeWS) -> None:
    aiohttp = _aiohttp()
    FakeClientSession.ws_instance = ws
    monkeypatch.setattr(aiohttp, "ClientSession", FakeClientSession)
    monkeypatch.setattr(aiohttp, "TCPConnector", FakeConnector)


def patch_token_update(monkeypatch, botpy: Any) -> None:
    async def _update(self: Any) -> None:
        self.access_token = "fake-token"
        self.expires_in = int(time.time()) + 3600

    monkeypatch.setattr(botpy.robot.Token, "update_access_token", _update)


def _hello() -> dict[str, Any]:
    return {"op": 10, "d": {"heartbeat_interval": 30000}}


def _ready() -> dict[str, Any]:
    return {
        "op": 0,
        "s": 1,
        "t": "READY",
        "d": {
            "version": 1,
            "session_id": "session-1",
            "shard": [0, 1],
            "user": {"id": "123456", "username": "fake-bot"},
        },
    }


def _resumed() -> dict[str, Any]:
    return {"op": 0, "s": 2, "t": "RESUMED", "d": {}}


# ---------------------------------------------------------------------------
# Real ControlledBotpyClient: hazard isolation + two-phase shutdown
# ---------------------------------------------------------------------------


async def test_controlled_client_gateway_isolated_and_two_phase_shutdown(
    monkeypatch, tmp_path: Path, caplog
) -> None:
    botpy = pytest.importorskip("botpy")
    monkeypatch.chdir(tmp_path)
    fake_ws = FakeWS()
    install_fake_aiohttp(monkeypatch, fake_ws)
    patch_token_update(monkeypatch, botpy)

    engine = FakeEngine()
    adapter = qqclient.BotpyGatewayAdapter(
        engine, qqclient.BotpyAdapterConfig(appid="app", secret="secret")
    )
    client = adapter.prepare()

    loop = asyncio.get_running_loop()
    handler_before = loop.get_exception_handler()

    fake_ws.push(_hello())
    fake_ws.push(_ready())
    fake_ws.push(_resumed())

    gateway_task = asyncio.create_task(adapter.run())
    await asyncio.wait_for(client.ready_event.wait(), 3)
    await asyncio.wait_for(client.resumed_event.wait(), 3)

    # No botpy.log in the working directory.
    assert not (tmp_path / "botpy.log").exists()

    # The host loop exception handler was never replaced.
    assert loop.get_exception_handler() is handler_before

    # RESUMED restarted the heartbeat instead of leaking a second task.
    heartbeats = [
        task
        for task in client._tracked_tasks
        if task.get_name() == "qq.botpy.heartbeat" and not task.done()
    ]
    assert len(heartbeats) == 1

    http = client.http
    assert http._session is not None
    assert http._session.closed is False

    # Phase 1: stop gateway, keep HTTP usable for in-flight passive replies.
    await client.close_gateway()
    assert fake_ws.closed is True
    assert client._active_ws == set()
    assert client._connection._session_list == []
    assert loop.get_exception_handler() is handler_before
    assert http._session.closed is False

    adapter.attach_client(client)
    result = await adapter.handle_outbound(
        out_event(
            "qq.send.group",
            {"group_openid": "g1", "content": "last", "msg_id": "m1"},
        )
    )
    assert result == {"id": "sent-message"}
    assert "request:https://api.sgroup.qq.com/v2/groups/g1/messages" in http._session.events

    # Phase 2: close HTTP.
    await client.close()
    assert http._session.closed is True
    await asyncio.wait_for(gateway_task, 3)
    assert not [task for task in client._tracked_tasks if not task.done()]


async def test_engine_shutdown_drains_last_outbound_before_http_close(
    monkeypatch, tmp_path: Path
) -> None:
    botpy = pytest.importorskip("botpy")
    monkeypatch.chdir(tmp_path)
    fake_ws = FakeWS()
    install_fake_aiohttp(monkeypatch, fake_ws)
    patch_token_update(monkeypatch, botpy)

    # Register a `system.shutdown` handler that waits briefly so `_cancel_input_tasks()`
    # finishes cancelling `run_botpy_gateway` (exiting `async with client:`),
    # and ONLY THEN pushes a final `qq.send.group` onto `Bus.OUT` during
    # `Engine._drain_runtime()`.
    drain_sender_module = """
    import asyncio
    import cera

    async def on_sys_shutdown(engine: cera.Engine, ev: cera.SysEvent) -> None:
        await asyncio.sleep(0.05)
        await engine.push_out(
            cera.OutEvent(
                type="qq.send.group",
                target="qq_message_botpy",
                data={
                    "scene": "group",
                    "group_openid": "g1",
                    "content": "drained after input cancelled",
                    "msg_id": "m-drain",
                },
            )
        )

    cera.add_handler("system.shutdown", on_sys_shutdown, bus=cera.Bus.SYS)
    """

    profile = _write_profile(
        tmp_path,
        extra_modules={"drain_sender": drain_sender_module},
        module_config=(
            "qq_message_botpy:\n"
            "      appid: app\n"
            "      secret: secret"
        ),
    )
    engine = Engine(profile)

    fake_ws.push(_hello())
    fake_ws.push(_ready())

    run_task = asyncio.create_task(engine.run())
    client = await _wait_for_client_ready(engine)
    http_session = client.http._session
    assert http_session is not None

    await engine.stop()
    await asyncio.wait_for(run_task, 5)

    assert fake_ws.closed is True
    assert http_session.closed is True

    requests = [
        event
        for event in http_session.events
        if event.startswith("request:") and "/v2/groups/g1/messages" in event
    ]
    assert requests, http_session.events
    assert http_session.events.index(requests[-1]) < http_session.events.index(
        "close"
    )


async def test_engine_rerun_and_multi_engine_isolation(tmp_path: Path) -> None:
    profile_a = _write_profile(tmp_path / "a")
    profile_b = _write_profile(tmp_path / "b")
    engine_a = Engine(profile_a)
    engine_b = Engine(profile_b)

    task_a = asyncio.create_task(engine_a.run())
    task_b = asyncio.create_task(engine_b.run())
    adapter_a = await _wait_for_adapter(engine_a)
    adapter_b = await _wait_for_adapter(engine_b)
    assert adapter_a is not adapter_b

    await engine_a.stop()
    await engine_b.stop()
    await asyncio.wait_for(asyncio.gather(task_a, task_b), 5)
    assert getattr(engine_a, "_qq_botpy_adapter", None) is None
    assert getattr(engine_b, "_qq_botpy_adapter", None) is None

    # Re-running the same Engine instance cleanly creates a fresh adapter.
    task_a2 = asyncio.create_task(engine_a.run())
    adapter_a2 = await _wait_for_adapter(engine_a)
    assert adapter_a2 is not adapter_a
    await engine_a.stop()
    await asyncio.wait_for(task_a2, 5)
    assert getattr(engine_a, "_qq_botpy_adapter", None) is None


# ---------------------------------------------------------------------------
# Helpers for temporary profiles
# ---------------------------------------------------------------------------


def _write_profile(
    tmp_path: Path,
    *,
    extra_modules: dict[str, str] | None = None,
    module_config: str = "qq_message_botpy: {}",
) -> Path:
    profile = tmp_path / "profile"
    module_root = profile / "module"
    module_root.mkdir(parents=True, exist_ok=True)
    shutil.copytree(
        QQ_SRC,
        module_root / "qq_message_botpy",
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    for name, source in (extra_modules or {}).items():
        package = module_root / name
        package.mkdir(parents=True, exist_ok=True)
        (package / "__init__.py").write_text(
            textwrap.dedent(source), encoding="utf-8"
        )
    (profile / "cera.yaml").write_text(
        "modules:\n  " + module_config.strip() + "\n", encoding="utf-8"
    )
    return profile


async def _wait_for_adapter(engine: Engine, timeout: float = 3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        adapter = getattr(engine, "_qq_botpy_adapter", None)
        if adapter is not None:
            return adapter
        await asyncio.sleep(0.01)
    raise AssertionError("qq_message_botpy adapter was not initialised")


async def _wait_for_client_ready(engine: Engine, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        adapter = getattr(engine, "_qq_botpy_adapter", None)
        client = getattr(adapter, "client", None) if adapter is not None else None
        if client is not None and client.ready_event.is_set():
            return client
        await asyncio.sleep(0.01)
    raise AssertionError("ControlledBotpyClient did not become ready")


def _loaded_qq_package(profile: Path):
    root = str(profile)
    for name, module in list(sys.modules.items()):
        if not name.startswith("_cera_loaded_") or not name.endswith(
            ".module.qq_message_botpy"
        ):
            continue
        filename = getattr(module, "__file__", "") or ""
        if filename.startswith(root):
            return module
    raise AssertionError("loaded qq_message_botpy package not found")
