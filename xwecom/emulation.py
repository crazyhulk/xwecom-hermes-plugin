"""The "full-capability IM" face the adapter shows to Hermes.

Hermes picks its richest delivery path for an adapter that can edit: edit-based streaming, an editable
tool-progress bubble, finalize edits. WeCom cannot edit, so this mixin emulates it on top of reply
streams (``messages.MessageBook``):

* ``send(..., metadata={"expect_edits": True})`` opens a live bubble and returns its virtual id; a plain
  ``send`` is a finished bubble on the same reply when one is available, else a proactive markdown send.
* ``edit_message(id, text, finalize=)`` re-renders that bubble (and rotates / continues it as needed).
* ``on_processing_complete`` seals whatever the turn left open (an interrupted turn never finalizes).
* the *turn bubble* (``turn_bubble.py``): ``on_processing_start`` registers one bubble per inbound
  message; it shows a status area (completed tools, running tools, "💭 Thinking (Ns)", short status
  notices) from the first model call / tool / reply (or after a few seconds), and the turn's own reply
  streams into it. Routing is conservative — see ``turn_bubble``. It closes in ``on_processing_complete``.
* outside a turn bubble, the tool timer redraws an overlay — ``⠹ terminal 12s`` — under the live bubble of the chat that is
  running a tool, between Hermes' own edits (fed by ``pre_tool_call`` / ``post_tool_call`` hooks).
* exec approvals render as a WeCom ``button_interaction`` template card; a click resolves the request
  through the published ``resolve_gateway_approval_card`` and updates the card in place.
* clarify prompts with choices render as a ``vote_interaction`` template card (checkbox + submit);
  a submit resolves through the published ``resolve_gateway_clarify``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Optional

from gateway.platforms.base import ExecApprovalPrompt, SendResult

from .messages import MessageBook
from .streaming import APP_CMD_RESPONSE_UPDATE
from .turn_bubble import STREAM_CURSORS, TurnBubbleMixin

logger = logging.getLogger(__name__)

SPINNER = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"
TIMER_TICK_SECONDS = 1.0
TIMER_SHOW_AFTER_SECONDS = 2.0  # quick tools never flash a timer
ROTATION_CHECK_SECONDS = 15.0
# Cursors Hermes appends to interim stream bodies (default " ▉"); stripped when the plugin seals a bubble
# itself.
_STREAM_CURSORS = STREAM_CURSORS


@dataclass
class _ToolRun:
    name: str
    started: float


@dataclass
class _ChatActivity:
    tools: dict[str, _ToolRun] = field(default_factory=dict)  # tool_call_id -> run


def _fmt_elapsed(seconds: float) -> str:
    seconds = int(seconds)
    return f"{seconds}s" if seconds < 60 else f"{seconds // 60}m{seconds % 60:02d}s"


class EmulatedEditingMixin(TurnBubbleMixin):
    """Needs from the adapter: ``_cached_reply_req_id``, ``_send_json``, ``_send_reply_request``,
    ``_send_markdown`` (non-stream fallback), ``name``, ``config``."""

    SUPPORTS_MESSAGE_EDITING = True
    REQUIRES_EDIT_FINALIZE = True  # every bubble must be closed with finish=true

    def _init_emulation(self) -> None:
        self._book = MessageBook(self)
        self._activity: dict[str, _ChatActivity] = {}
        self._approval_cards: dict[str, dict[str, Any]] = {}  # task_id -> card state
        self._clarify_cards: dict[str, dict[str, Any]] = {}  # task_id -> clarify card state
        self._ticker_task: Optional[asyncio.Task] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._init_turns()

    # ── lifecycle ───────────────────────────────────────────────────────
    def _start_ticker(self) -> None:
        # Tool hooks run on agent worker threads and hop onto this loop (hooks._dispatch).
        self._loop = asyncio.get_running_loop()
        if self._ticker_task is None or self._ticker_task.done():
            self._ticker_task = asyncio.create_task(self._ticker())

    async def _stop_ticker(self) -> None:
        task, self._ticker_task = self._ticker_task, None
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _ticker(self) -> None:
        """One loop drives both the tool-timer redraw and the 10-minute bubble rotation."""
        last_rotation_check = 0.0
        while True:
            await asyncio.sleep(TIMER_TICK_SECONDS)
            try:
                now = time.monotonic()
                await self._tick_turns(now)
                # Periodic timer redraw disabled: every stream content update re-triggers WeCom's
                # native typing animation, which flashes when updates arrive once a second.
                if now - last_rotation_check >= ROTATION_CHECK_SECONDS:
                    last_rotation_check = now
                    await self._book.rotate_due()
                    self._book.forget_closed()
                    self._forget_closed_turns(now)
            except Exception as exc:  # a tick must never kill the loop
                logger.debug("[%s] ticker error: %s", self.name, exc)

    # ── Hermes edit surface ─────────────────────────────────────────────
    def prefers_fresh_final_streaming(self, content: str, metadata: Optional[dict[str, Any]] = None) -> bool:
        return False  # a "fresh final" would need delete_message, which WeCom does not have

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None,
                   metadata: Optional[dict[str, Any]] = None) -> SendResult:
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        metadata = dict(metadata or {})
        folded = await self._send_into_turn(chat_id, content, reply_to, metadata)
        if folded is not None:
            return folded
        return await self._send_outside_turn(chat_id, content, reply_to, metadata)

    async def _send_outside_turn(self, chat_id: str, content: str, reply_to: Optional[str],
                                 metadata: dict[str, Any]) -> SendResult:
        """The pre-turn path: its own bubble on the reply when a req_id is usable, else markdown."""
        expect_edits = bool(metadata.get("expect_edits"))
        req_id = None if metadata.get("force_proactive_send") else self._cached_reply_req_id(chat_id, reply_to or metadata.get("reply_to_message_id"))
        if req_id and (expect_edits or not metadata.get("is_approval_prompt")):
            msg = await self._book.create(chat_id, req_id, content, finalize=not expect_edits)
            if msg is not None:
                return SendResult(success=True, message_id=msg.message_id)
            logger.info("[%s] stream bubble unavailable for chat %s; falling back to markdown", self.name, chat_id)
        return await self._send_markdown(chat_id, content, reply_to=reply_to, metadata=metadata)

    async def edit_message(self, chat_id: str, message_id: str, content: str, *, finalize: bool = False,
                           metadata: Optional[dict[str, Any]] = None) -> SendResult:
        if message_id in self._turn_ids:
            return await self._edit_turn_part(message_id, content, finalize=finalize)
        msg = self._book.get(message_id)
        if msg is None:
            return SendResult(success=False, error="unknown message (not an editable xwecom bubble)")
        # The progress lane rewrites its whole line list: an edit continuing a closed bubble starts at the
        # changed line, never at a bare suffix like "(×2)".
        whole_lines = self._send_lane() == "progress"
        if not await self._book.update(msg, content, finalize=finalize, whole_lines=whole_lines):
            return SendResult(success=False, error="WeCom stream unavailable")
        return SendResult(success=True, message_id=message_id)

    async def delete_message(self, chat_id: str, message_id: str) -> bool:
        return False  # WeCom bots cannot recall a message

    async def on_processing_start(self, event: Any) -> None:
        logger.info("[%s] on_processing_start chat=%s msg=%s", self.name,
                    getattr(getattr(event, "source", None), "chat_id", None), getattr(event, "message_id", None))
        await self._start_turn(event)
        parent = getattr(super(), "on_processing_start", None)
        if parent is not None:
            await parent(event)

    async def on_processing_complete(self, event: Any, outcome: Any) -> None:
        """The turn is over: close its turn bubble, drop its tool timers and seal any bubble it left open
        (another session's live turn bubble in the same group keeps going)."""
        chat_id = str(getattr(getattr(event, "source", None), "chat_id", "") or "")
        live_turn_msgs = await self._complete_turns(event)
        self._activity.pop(chat_id, None)
        for msg in self._book.open_messages(chat_id=chat_id):
            if msg.message_id not in live_turn_msgs:
                await self._book.close(msg, strip_suffixes=_STREAM_CURSORS)
        parent = getattr(super(), "on_processing_complete", None)
        if parent is not None:
            await parent(event, outcome)

    # ── tool timer ──────────────────────────────────────────────────────
    def tool_started(self, chat_id: str, tool_call_id: str, tool_name: str, message_id: str = "",
                     at: Optional[float] = None, session: str = "", turn_id: str = "") -> None:
        if not chat_id:
            return
        key, now = tool_call_id or uuid.uuid4().hex, at if at is not None else time.monotonic()
        if not self._turn_tool_started(chat_id, key, tool_name, message_id, now, session=session, turn_id=turn_id):
            self._activity.setdefault(chat_id, _ChatActivity()).tools[key] = _ToolRun(tool_name or "tool", now)

    def tool_finished(self, chat_id: str, tool_call_id: str, message_id: str = "", at: Optional[float] = None) -> None:
        if self._turn_tool_finished(chat_id, tool_call_id, message_id, at if at is not None else time.monotonic()):
            return
        activity = self._activity.get(chat_id)
        if activity is not None:
            activity.tools.pop(tool_call_id, None)

    def _overlay_for(self, chat_id: str, now: float) -> str:
        activity = self._activity.get(chat_id)
        if not activity or not activity.tools:
            return ""
        frame = SPINNER[int(now) % len(SPINNER)]
        lines = [f"{frame} {run.name} {_fmt_elapsed(now - run.started)}"
                 for run in activity.tools.values() if now - run.started >= TIMER_SHOW_AFTER_SECONDS]
        return "\n".join(lines)

    async def _redraw_timers(self) -> None:
        now = time.monotonic()
        for chat_id in list(self._activity):
            overlay = self._overlay_for(chat_id, now)
            # Draw on the newest open bubble of the chat (the tool-progress bubble while tools run); a turn
            # bubble draws its own status area.
            turn_msgs = {t.msg.message_id for t in self._turns.get(chat_id, ())}
            bubbles = [m for m in self._book.open_messages(chat_id=chat_id) if m.message_id not in turn_msgs]
            if bubbles and not bubbles[-1].lock.locked():
                await self._book.set_overlay(bubbles[-1], overlay)  # skip if a render holds the lock; redraws next tick
            if not overlay and not (self._activity.get(chat_id) and self._activity[chat_id].tools):
                self._activity.pop(chat_id, None)

    # ── exec approval card ──────────────────────────────────────────────
    _CARD_STYLE = {"primary": 1, "danger": 3}

    async def _send_exec_approval_prompt(self, prompt: ExecApprovalPrompt) -> SendResult:
        req_id = self._cached_reply_req_id(prompt.chat_id, None)
        if not req_id:
            return SendResult(success=False, error="no reply context for an approval card")
        task_id = f"hermes_ap_{uuid.uuid4().hex[:12]}"
        card = {
            "card_type": "button_interaction",
            "main_title": {"title": "⚠️ Hermes", "desc": prompt.text[:512]},
            "task_id": task_id,
            "button_list": [{"text": label, "style": self._CARD_STYLE.get(style, 2), "key": choice}
                            for label, choice, style in prompt.actions],
        }
        try:
            response = await self._send_reply_request(req_id, {"msgtype": "template_card", "template_card": card})
        except Exception as exc:
            return SendResult(success=False, error=f"approval card failed: {exc}")
        if response.get("errcode") not in (0, None):
            return SendResult(success=False, error=f"approval card rejected: {response.get('errmsg')}")
        self._approval_cards[task_id] = {"session_key": prompt.session_key, "request_id": prompt.request_id,
                                         "chat_id": prompt.chat_id, "card": card, "labels": {c: l for l, c, _ in prompt.actions}}
        return SendResult(success=True, message_id=task_id)

    async def _on_template_card_event(self, payload: dict[str, Any]) -> bool:
        """Button click → resolve the approval (or clarify) it was rendered for, then update the card
        in place. True if handled."""
        body = payload.get("body") or {}
        event = (body.get("event") or {}).get("template_card_event") or {}
        task_id, choice = str(event.get("task_id") or ""), str(event.get("event_key") or "")
        state = self._approval_cards.get(task_id)
        if state is None:
            clarify = self._clarify_cards.get(task_id)
            if clarify is None:
                return False
            return await self._on_clarify_card_event(payload, event, clarify)
        clicker = str((body.get("from") or {}).get("userid") or "")
        resolved = 0
        try:
            try:
                from approval.gate import resolve_gateway_approval_card
            except ImportError:  # older Hermes (approval moved out of tools/)
                from tools.approval import resolve_gateway_approval_card
            resolved = resolve_gateway_approval_card(state["session_key"], choice, state["request_id"],
                                                     actor_id=clicker or None, extra=self.config.extra)
        except Exception as exc:
            logger.error("[%s] approval resolve failed: %s", self.name, exc)
        if resolved:
            self._approval_cards.pop(task_id, None)
        label = state["labels"].get(choice, choice) if resolved else "已失效 / expired"
        card = dict(state["card"], button_list=[{"text": f"✓ {label}", "style": 2, "key": "done"}],
                    replace_text=f"✓ {label}")
        req_id = str((payload.get("headers") or {}).get("req_id") or "")
        try:
            await self._send_json({"cmd": APP_CMD_RESPONSE_UPDATE, "headers": {"req_id": req_id},
                                   "body": {"response_type": "update_template_card", "template_card": card,
                                            **({"userids": [clicker]} if clicker else {})}})
        except Exception as exc:
            logger.debug("[%s] approval card update failed: %s", self.name, exc)
        logger.info("[%s] approval click task=%s choice=%s resolved=%d by=%s", self.name, task_id, choice, resolved, clicker)
        return True

    # ── clarify card (vote_interaction) ─────────────────────────────────
    # WeCom template-card limits (developer.work.weixin.qq.com path/101032): checkbox option text
    # ≤11 chars, ≤20 options, main_title.title ≤26 chars, task_id ≤128 bytes of [0-9a-zA-Z_-@].
    CLARIFY_MAX_OPTIONS = 20
    CLARIFY_OPTION_CHARS = 11
    CLARIFY_TITLE_CHARS = 26
    CLARIFY_SUBMIT_KEY = "submit"

    @staticmethod
    def _clarify_pending(clarify_id: str) -> Any:
        """The pending clarify entry from either Hermes layout (``approval.clarify_gateway`` on
        newer core, ``tools.clarify_gateway`` on older). None when unknown/answered."""
        try:
            from approval.clarify_gateway import get_pending  # newer core
            return get_pending(clarify_id)
        except ImportError:
            pass
        except Exception:
            return None
        try:
            from tools import clarify_gateway as cg  # older core: no get_pending helper
            with cg._lock:
                entry = cg._entries.get(clarify_id)
            return entry if entry is not None and not entry.event.is_set() else None
        except Exception:
            return None

    @staticmethod
    def _clarify_resolve(clarify_id: str, response: str) -> bool:
        try:
            from approval.clarify_gateway import resolve_gateway_clarify  # newer core
        except ImportError:
            from tools.clarify_gateway import resolve_gateway_clarify  # older core
        return bool(resolve_gateway_clarify(clarify_id, response))

    def _clarify_card(self, question: str, labels: list[str], clarify_id: str, multi: bool) -> dict[str, Any]:
        options = [{"id": f"o{i}", "text": (labels[i].strip() or str(i + 1))[: self.CLARIFY_OPTION_CHARS]}
                   for i in range(len(labels))]
        return {
            "card_type": "vote_interaction",
            "main_title": {"title": f"❓ {question}".strip()[: self.CLARIFY_TITLE_CHARS],
                           "desc": "可多选，选好后点提交" if multi else "选一项后点提交"},
            "checkbox": {"question_key": f"q_{clarify_id}", "mode": 1 if multi else 0, "option_list": options},
            "submit_button": {"text": "提交", "key": self.CLARIFY_SUBMIT_KEY},
            "task_id": f"hermes_cl_{clarify_id}",
        }

    @staticmethod
    def _closed_clarify_card(card: dict[str, Any], answered: bool) -> dict[str, Any]:
        closed = dict(card)
        checkbox = dict(card.get("checkbox") or {})
        checkbox["disable"] = True  # only honoured on update (doc 101032)
        closed["checkbox"] = checkbox
        closed["submit_button"] = {"text": "✓ 已提交" if answered else "已失效 / expired",
                                   "key": (card.get("submit_button") or {}).get("key", "submit")}
        return closed

    async def send_clarify(self, chat_id: str, question: str, choices: Optional[list], clarify_id: str,
                           session_key: str, metadata: Optional[dict[str, Any]] = None) -> SendResult:
        """Clarify with choices → a ``vote_interaction`` card (checkbox + 提交) resolved through the
        published ``resolve_gateway_clarify``. Open-ended, >20 options or no reply context → base
        numbered text + ``mark_awaiting_text`` (typed numeric picks still resolve either way)."""
        fallback = dict(chat_id=chat_id, question=question, choices=choices, clarify_id=clarify_id,
                        session_key=session_key, metadata=metadata)
        if not choices or len(choices) > self.CLARIFY_MAX_OPTIONS:
            return await super().send_clarify(**fallback)
        req_id = self._cached_reply_req_id(chat_id, None)
        if not req_id:
            return await super().send_clarify(**fallback)
        entry = self._clarify_pending(clarify_id)
        multi = bool(getattr(entry, "multi_select", False))
        labels = [str(c) for c in choices]
        card = self._clarify_card(question, labels, clarify_id, multi)
        # Labels/title are clipped by the card: post the full numbered list first when anything is cut.
        clipped = len(f"❓ {question}") > self.CLARIFY_TITLE_CHARS or any(
            len(label.strip()) > self.CLARIFY_OPTION_CHARS for label in labels)
        try:
            if clipped:
                numbered = "\n".join(f"{i}. {label}" for i, label in enumerate(labels, start=1))
                await self._send_reply_markdown(req_id, f"❓ {question}\n\n{numbered}\n\n在下方卡片中选择后点「提交」。")
            response = await self._send_reply_request(req_id, {"msgtype": "template_card", "template_card": card})
        except Exception as exc:
            logger.warning("[%s] clarify card failed: %s — falling back to numbered text", self.name, exc)
            return await super().send_clarify(**fallback)
        if response.get("errcode") not in (0, None):
            logger.warning("[%s] clarify card rejected: %s — falling back to numbered text", self.name, response.get("errmsg"))
            return await super().send_clarify(**fallback)
        self._clarify_cards[card["task_id"]] = {
            "clarify_id": clarify_id, "session_key": session_key, "chat_id": chat_id,
            "question_key": card["checkbox"]["question_key"], "choices": labels, "multi": multi,
            "card": card, "submit_key": self.CLARIFY_SUBMIT_KEY,
        }
        if len(self._clarify_cards) > 128:  # unanswered cards are never clicked: bound the table
            self._clarify_cards.pop(next(iter(self._clarify_cards)))
        return SendResult(success=True, message_id=card["task_id"])

    async def _on_clarify_card_event(self, payload: dict[str, Any], event: dict[str, Any],
                                     state: dict[str, Any]) -> bool:
        """Submit click on a clarify card → resolve the pending clarify, then close the card."""
        task_id = str(event.get("task_id") or "")
        req_id = str((payload.get("headers") or {}).get("req_id") or "")
        clicker = str(((payload.get("body") or {}).get("from") or {}).get("userid") or "")
        picks: list[str] = []
        for item in ((event.get("selected_items") or {}).get("selected_item") or []):
            if isinstance(item, dict) and str(item.get("question_key") or "") == state["question_key"]:
                ids = (item.get("option_ids") or {}).get("option_id") or []
                picks.extend(str(x) for x in (ids if isinstance(ids, list) else [ids]))
        indices = sorted({int(p[1:]) for p in picks
                          if p.startswith("o") and p[1:].isdigit() and int(p[1:]) < len(state["choices"])})
        picked = [state["choices"][i] for i in indices]
        resolved = False
        if str(event.get("event_key") or "") == state["submit_key"] and picked:
            # Same wire format a typed multi-select reply coerces to: a JSON array of choice labels.
            answer = json.dumps(picked, ensure_ascii=False) if state["multi"] else picked[0]
            try:
                resolved = self._clarify_resolve(state["clarify_id"], answer)
            except Exception as exc:
                logger.error("[%s] clarify resolve failed: %s", self.name, exc)
        if resolved:
            self._clarify_cards.pop(task_id, None)
        card = self._closed_clarify_card(state["card"], resolved)
        try:
            await self._send_json({"cmd": APP_CMD_RESPONSE_UPDATE, "headers": {"req_id": req_id},
                                   "body": {"response_type": "update_template_card", "template_card": card,
                                            **({"userids": [clicker]} if clicker else {})}})
        except Exception as exc:
            logger.debug("[%s] clarify card update failed: %s", self.name, exc)
        logger.info("[%s] clarify submit task=%s picked=%d resolved=%d by=%s",
                    self.name, task_id, len(picked), resolved, clicker)
        return True
