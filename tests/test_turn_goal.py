"""``/goal`` runs (xwtest/jarvis 2026-11-20: every tool line became its own bubble).

* The kickoff re-runs the ``/goal`` command's message id with a NEW event, after the command's own turn closed.
* Each continuation is a synthetic prompt with NO message id, admitted through the adapter lifecycle; its
  hooks carry an empty message id and the hook session key, and its replies are unanchored."""
from __future__ import annotations

import asyncio
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from test_turn_bubble import Event, Host, _intake, run, send_progress_messages, settle  # noqa: E402


def _goal_command(h: Host) -> Event:
    ev = h.inbound("u1", "u1", "g1", "R1")
    ev.get_command = lambda: "goal"
    return ev


def test_goal_kickoff_after_the_command_turn_closed_gets_its_own_bubble():
    async def go():
        h = Host()
        cmd = _goal_command(h)
        await h._start_turn(cmd)  # on_processing_start of the /goal command itself
        await h.send("u1", "⊙ Goal set (800-turn budget)", reply_to="g1", metadata={"notify": True})
        await h._complete_turns(cmd)
        kickoff = Event("u1", "u1", "g1")  # core's kickoff: same message id, a new event
        await h._start_turn(kickoff)
        h.llm_request_started("u1", "g1", at=0.0)
        h._turn_tool_started("u1", "c1", "terminal", "g1", 0.0)
        await asyncio.create_task(send_progress_messages(h, ("send", "u1", "💻 terminal: ssh box ls")))
        h._turn_tool_finished("u1", "c1", "g1", 1.0)
        h.llm_request_started("u1", "g1", at=1.0)
        h._turn_tool_started("u1", "c2", "terminal", "g1", 1.0)
        await asyncio.create_task(send_progress_messages(h, ("send", "u1", "💻 terminal: ssh box cat")))
        await h.send("u1", "第一轮结论", reply_to="g1", metadata={"notify": True})
        await h._complete_turns(kickoff)
        await h._start_turn(kickoff)  # a stray repeat of the SAME event still never reopens
        await settle()
        return h
    h = run(go())
    assert h.outside == [], h.outside  # no tool line took the one-bubble-per-send path
    assert h.wire.visible() == ["⊙ Goal set (800-turn budget)", "第一轮结论"], h.wire.visible()
    assert len(h._turns["u1"]) == 2


def test_goal_continuation_without_a_message_id_renders_in_one_bubble():
    async def go():
        h = Host()
        ev = _intake(h, "u1", "u1", "m1", "R1")
        await h._start_turn(ev)
        await h.send("u1", "上一轮", reply_to="m1", metadata={"notify": True})
        await h._complete_turns(ev)
        cont = Event("u1", "u1", None)  # _synthetic_prompt_event: message_id=None
        await h._start_turn(cont)
        h.llm_request_started("u1", "", at=0.0, session="u1")
        h._turn_tool_started("u1", "c1", "terminal", "", 0.0, session="u1")
        await asyncio.create_task(send_progress_messages(h, ("send", "u1", "💻 terminal: ssh box ls")))
        first = await asyncio.create_task(send_progress_messages(h, ("send", "u1", "💻 terminal: ssh box ls")))
        await asyncio.create_task(send_progress_messages(h, ("edit", first[0].message_id, "💻 terminal: ssh box ls (×2)")))
        h._turn_tool_finished("u1", "c1", "", 1.0)
        h.llm_request_started("u1", "", at=1.0, session="u1")
        r = await h.send("u1", "续跑结论 ▉", metadata={"expect_edits": True})
        await h._edit_turn_part(r.message_id, "续跑结论。", finalize=True)
        await h.send("u1", "续跑结论。", metadata={"notify": True})
        await h._complete_turns(cont)
        await settle()
        return h
    h = run(go())
    assert h.outside == [] and h.markdown == [], (h.outside, h.markdown)
    assert h.wire.visible()[0] == "上一轮"
    assert len(h.wire.visible()) == 2 and h.wire.visible()[1].startswith("续跑结论。"), h.wire.visible()
    assert all(t.closed for t in h._turns["u1"])


def test_cron_delivery_with_no_live_turn_still_keeps_its_own_message():
    async def go():
        h = Host()
        await h.send("u1", "日报", metadata={"notify": True})
        return h
    assert run(go()).outside == [("u1", "日报")]


def test_continuation_reply_anchored_on_the_closed_kickoff_joins_the_continuation_turn():
    async def go():
        h = Host()
        ev = _intake(h, "u1", "u1", "g1", "R1")
        await h._start_turn(ev)
        await h.send("u1", "第一轮", reply_to="g1", metadata={"notify": True})
        await h._complete_turns(ev)
        cont = Event("u1", "u1", None)
        await h._start_turn(cont)
        h.llm_request_started("u1", "g1", at=0.0, session="u1")  # hooks still name the chain's first message
        r = await h.send("u1", "第二轮 ▉", reply_to="g1", metadata={"expect_edits": True})
        await h._edit_turn_part(r.message_id, "第二轮。", finalize=True)
        await h._complete_turns(cont)
        await h.send("u1", "迟到的状态", reply_to="g1", metadata={})  # unmarked: never folded
        await settle()
        return h
    h = run(go())
    assert h.wire.visible() == ["第一轮", "第二轮。"], h.wire.visible()
    assert h.outside == [("u1", "迟到的状态")], h.outside


def test_goal_resume_progress_anchored_on_the_closed_command_lands_in_the_continuation_bubble():
    """jarvis 2026-11-21 08:41: ``/goal resume`` answers and its turn closes; the continuation (no message id)
    opens a synthetic turn, but core's progress / status lanes still anchor on the resume command's id."""
    async def go():
        h = Host()
        cmd = _intake(h, "u1", "u1", "r1", "R1")
        await h._start_turn(cmd)
        await h.send("u1", "↻ Goal resumed", reply_to="r1", metadata={"notify": True})
        cont = Event("u1", "u1", None)
        await h._start_turn(cont)  # hands over (closes) the command's turn
        h.llm_request_started("u1", "r1", at=0.0)
        h._turn_tool_started("u1", "c1", "terminal", "r1", 0.0)
        first = await asyncio.create_task(send_progress_messages(
            h, ("send", "u1", "💻 terminal: ssh box ls", "r1")))
        await asyncio.create_task(send_progress_messages(h, ("edit", first[0].message_id, "💻 terminal: ssh box ls (×2)")))
        h._turn_tool_finished("u1", "c1", "r1", 1.0)
        await h.send("u1", "续跑结论", reply_to="r1", metadata={"notify": True})
        await h._complete_turns(cont)
        await settle()
        return h
    h = run(go())
    assert h.outside == [], h.outside
    assert h.wire.visible() == ["↻ Goal resumed", "续跑结论"], h.wire.visible()
