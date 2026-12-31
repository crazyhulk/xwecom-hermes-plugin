"""Clarify prompts with choices as a WeCom ``vote_interaction`` template card: the checkbox is
submitted with ``submit_button`` and the callback carries ``selected_items``; a submit resolves the
pending clarify through the published ``resolve_gateway_clarify`` and closes the card in place.
Open-ended prompts, >20 options and a rejected card fall back to the base numbered text.
"""
from __future__ import annotations

import asyncio
import json
import pathlib
import sys
import types

_ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT))

from xwecom.adapter import WeComAdapter  # noqa: E402
from gateway.platforms.base import BasePlatformAdapter, SendResult  # noqa: E402

try:
    from approval import clarify_gateway as cg  # newer core
except ImportError:  # older core
    from tools import clarify_gateway as cg  # type: ignore[no-redef]


class _Adapter(WeComAdapter):
    name = "xw-test"


def _adapter(ack=None):
    a = _Adapter.__new__(_Adapter)
    a._last_chat_req_ids = {"user1": "REQ-1"}
    a._reply_req_ids = {}
    a._clarify_cards = {}
    a._approval_cards = {}
    a._reply_queues = {}
    a._pending_responses = {}
    a.config = types.SimpleNamespace(extra={})
    a.sent = []

    async def send_reply_request(req_id, body, cmd=None, timeout=None):
        a.sent.append((req_id, body))
        return {"errcode": 0} if ack is None else ack

    async def send_reply_markdown(req_id, content):
        a.sent.append((req_id, {"msgtype": "markdown", "markdown": {"content": content}}))
        return {"errcode": 0}

    async def send_json(payload):
        a.sent.append((None, payload))

    a._send_reply_request = send_reply_request
    a._send_reply_markdown = send_reply_markdown
    a._send_json = send_json
    return a


def run(coro):
    return asyncio.run(coro)


def _register(clarify_id, choices, multi=False):
    cg.register(clarify_id=clarify_id, session_key="sess-1", question="Q", choices=choices, multi_select=multi)
    return cg._entries[clarify_id]


def _clear():
    cg.clear_session("sess-1")


def _event(task_id, event_key, picks=()):
    return {"cmd": "aibot_event_callback", "headers": {"req_id": "EVT-1"},
            "body": {"from": {"userid": "user1"}, "event": {"eventtype": "template_card_event", "template_card_event": {
                "task_id": task_id, "event_key": event_key,
                "selected_items": {"selected_item": [{"question_key": "q_cl1", "option_ids": {"option_id": list(picks)}}]}}}}}


def test_send_clarify_renders_vote_card_and_remembers_it():
    a = _adapter()
    _register("cl1", ["甲", "乙", "丙"])
    try:
        res = run(a.send_clarify("user1", "选哪个", ["甲", "乙", "丙"], "cl1", "sess-1"))
        assert res.success, res
        body = a.sent[-1][1]
        assert body["msgtype"] == "template_card", body
        card = body["template_card"]
        assert card["card_type"] == "vote_interaction"
        assert card["checkbox"]["mode"] == 0
        assert card["checkbox"]["question_key"] == "q_cl1"
        assert [o["id"] for o in card["checkbox"]["option_list"]] == ["o0", "o1", "o2"]
        assert [o["text"] for o in card["checkbox"]["option_list"]] == ["甲", "乙", "丙"]
        assert card["submit_button"]["key"] == "submit"
        assert card["task_id"] == "hermes_cl_cl1"
        assert card["task_id"] in a._clarify_cards
    finally:
        _clear()


def test_multi_select_uses_mode_1_and_sends_json_array():
    a = _adapter()
    _register("cl1", ["甲", "乙", "丙"], multi=True)
    try:
        run(a.send_clarify("user1", "选哪些", ["甲", "乙", "丙"], "cl1", "sess-1"))
        card = a.sent[-1][1]["template_card"]
        assert card["checkbox"]["mode"] == 1
        run(a._dispatch_payload(_event(card["task_id"], "submit", ["o2", "o0"])))
        entry = cg._entries["cl1"]
        assert entry.event.is_set()
        assert json.loads(entry.response) == ["甲", "丙"], entry.response  # choice order, not click order
    finally:
        _clear()


def test_single_select_submit_resolves_and_closes_card():
    a = _adapter()
    _register("cl1", ["甲", "乙"])
    try:
        run(a.send_clarify("user1", "选哪个", ["甲", "乙"], "cl1", "sess-1"))
        task_id = a._clarify_cards and next(iter(a._clarify_cards))
        run(a._dispatch_payload(_event(task_id, "submit", ["o1"])))
        assert cg._entries["cl1"].response == "乙"
        assert task_id not in a._clarify_cards
        update = a.sent[-1][1]
        assert update["cmd"] == "aibot_respond_update_msg"
        closed = update["body"]["template_card"]
        assert closed["checkbox"]["disable"] is True
        assert closed["submit_button"]["text"] == "✓ 已提交"
    finally:
        _clear()


def test_expired_card_click_does_not_resolve_and_says_so():
    a = _adapter()
    _register("cl1", ["甲", "乙"])
    try:
        run(a.send_clarify("user1", "选哪个", ["甲", "乙"], "cl1", "sess-1"))
        cg.resolve_gateway_clarify("cl1", "甲")  # answered elsewhere (typed reply)
        task_id = next(iter(a._clarify_cards))
        run(a._dispatch_payload(_event(task_id, "submit", ["o0"])))
        assert a.sent[-1][1]["body"]["template_card"]["submit_button"]["text"] == "已失效 / expired"
    finally:
        _clear()


def test_unknown_task_id_is_not_handled():
    a = _adapter()
    assert run(a._dispatch_payload(_event("nope", "submit", ["o0"]))) is None
    assert a.sent == []


def test_long_labels_send_full_list_before_the_card():
    a = _adapter()
    choices = ["这是一个非常非常长的选项文本", "短"]
    _register("cl1", choices)
    try:
        run(a.send_clarify("user1", "问题", choices, "cl1", "sess-1"))
        assert a.sent[0][1]["msgtype"] == "markdown"
        assert choices[0] in a.sent[0][1]["markdown"]["content"]
        assert a.sent[1][1]["msgtype"] == "template_card"
        assert a.sent[1][1]["template_card"]["checkbox"]["option_list"][0]["text"] == choices[0][:11]
    finally:
        _clear()


def test_open_ended_falls_back_to_base_text(monkeypatch):
    calls = []

    async def base(self, **kw):
        calls.append(kw)
        return SendResult(success=True, message_id="base")

    monkeypatch.setattr(BasePlatformAdapter, "send_clarify", base)
    a = _adapter()
    res = run(a.send_clarify("user1", "随便说", None, "cl1", "sess-1"))
    assert res.message_id == "base" and calls and calls[0]["clarify_id"] == "cl1"
    assert a.sent == []


def test_more_than_20_options_falls_back_to_base_text(monkeypatch):
    calls = []

    async def base(self, **kw):
        calls.append(kw)
        return SendResult(success=True, message_id="base")

    monkeypatch.setattr(BasePlatformAdapter, "send_clarify", base)
    a = _adapter()
    res = run(a.send_clarify("user1", "选", [str(i) for i in range(21)], "cl1", "sess-1"))
    assert res.message_id == "base" and calls
    assert a.sent == []


def test_rejected_card_falls_back_to_base_text(monkeypatch):
    calls = []

    async def base(self, **kw):
        calls.append(kw)
        return SendResult(success=True, message_id="base")

    monkeypatch.setattr(BasePlatformAdapter, "send_clarify", base)
    a = _adapter(ack={"errcode": 846608, "errmsg": "rejected"})
    _register("cl1", ["甲", "乙"])
    try:
        res = run(a.send_clarify("user1", "选哪个", ["甲", "乙"], "cl1", "sess-1"))
        assert res.message_id == "base" and calls
        assert a._clarify_cards == {}
    finally:
        _clear()
