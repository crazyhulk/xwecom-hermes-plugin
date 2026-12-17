"""``_send_json`` must bound the outbound write. A half-open WeCom socket (write buffer wedged, inbound
pings still arriving) made aiohttp's send await the drain with no timeout, suspending the sender — and any
``msg.lock`` it held — forever, which froze the whole turn-bubble ticker (2026-12-17)."""
from __future__ import annotations

import asyncio
import pathlib
import sys

_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_ROOT))
from xwecom import adapter as adapter_mod  # noqa: E402
from xwecom.adapter import WeComAdapter  # noqa: E402


class _TestAdapter(WeComAdapter):
    name = "xw-test"  # shadow the read-only platform-name property for the bare test instance


class _StuckWS:
    """Inbound is fine but the write never drains (server stopped reading)."""
    def __init__(self) -> None:
        self.closed = False
        self.close_called = False
        self.aborted = False
        outer = self

        class _T:
            def abort(self_t) -> None:
                outer.aborted = True

        self._writer = type("W", (), {"transport": _T()})()

    async def send_json(self, payload: object) -> None:
        await asyncio.Event().wait()  # a wedged write never completes

    async def close(self) -> None:
        self.close_called = True


def _run(coro):
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


def test_send_json_bounds_a_wedged_write_and_aborts_the_socket():
    async def go():
        a = _TestAdapter.__new__(_TestAdapter)
        ws = _StuckWS()
        a._ws = ws
        old = adapter_mod.SEND_TIMEOUT_SECONDS
        adapter_mod.SEND_TIMEOUT_SECONDS = 0.05
        raised = False
        try:
            try:
                await asyncio.wait_for(a._send_json({"x": 1}), timeout=2.0)
            except (asyncio.TimeoutError, TimeoutError):
                raised = True
            await asyncio.sleep(0.05)  # let the detached close task run
        finally:
            adapter_mod.SEND_TIMEOUT_SECONDS = old
        return raised, ws.aborted, ws.close_called
    raised, aborted, closed = _run(go())
    assert raised, "a wedged send must raise, not suspend forever"
    assert aborted, "a write-dead socket must be aborted so the listen loop reconnects"
    assert closed, "close() is attempted as the fallback teardown"
