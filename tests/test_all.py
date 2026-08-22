"""15 tests covering each loop, LLM leaves, kill-switch, breaker."""
from __future__ import annotations
import asyncio
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.config import Settings
from app.llm import (
    Classification, RouteDecision, Summary,
    classify_ticket, route_failure, summarize_state_change,
)
from app.loops import LoopRunner


def _sync(coro):
    return asyncio.get_event_loop().run_until_complete(coro)


# --- helpers -----------------------------------------------------------
def _fake_state():
    st = MagicMock()
    st.claim_lease = AsyncMock(return_value=True)
    st.release_lease = AsyncMock()
    st.get_lease = AsyncMock(return_value={"worker": "w", "ts": time.time() - 10})
    st.bump_retry = AsyncMock(return_value=1)
    st.get_retry = AsyncMock(return_value=0)
    st.record_result = AsyncMock()
    st.failure_rate = AsyncMock(return_value=(0.0, 0))
    st.hourly_llm_cost = AsyncMock(return_value=0.0)
    st.add_llm_cost = AsyncMock(return_value=0.001)
    return st


def _fake_pool(worker="http://w:8000"):
    p = MagicMock()
    p.pick_free = AsyncMock(return_value=worker)
    p.dispatch = AsyncMock(return_value={"text": "ok", "cost_usd": 0.01})
    return p


def _fake_kafka():
    k = MagicMock()
    k.publish = AsyncMock(return_value=True)
    return k


def _fake_matrix(rows):
    m = MagicMock()
    m.snapshot = AsyncMock(return_value=rows)
    return m


def _runner(rows, kill_path="/tmp/does_not_exist_never"):
    s = Settings(anthropic_api_key="x", kill_switch_path=kill_path)
    return LoopRunner(s, _fake_state(), _fake_matrix(rows), _fake_pool(), _fake_kafka()), s


# --- LLM leaves (parse ok, parse fail -> fallback, api fail -> fallback)
class _FakeUsage:
    input_tokens = 100
    output_tokens = 50


class _FakeContent:
    def __init__(self, text): self.type, self.text = "text", text


class _FakeMsg:
    def __init__(self, text): self.content, self.usage = [_FakeContent(text)], _FakeUsage()


@pytest.mark.asyncio
async def test_01_classify_ok():
    with patch("app.llm._get_client") as gc:
        gc.return_value.messages.create = AsyncMock(
            return_value=_FakeMsg('{"sf_id":"SF-30","confidence":0.9}'))
        r = await classify_ticket({"ticket_key": "STOL-1"})
    assert isinstance(r, Classification) and r.sf_id == "SF-30"


@pytest.mark.asyncio
async def test_02_classify_parse_fallback():
    with patch("app.llm._get_client") as gc:
        gc.return_value.messages.create = AsyncMock(
            return_value=_FakeMsg("not json at all"))
        r = await classify_ticket({"ticket_key": "STOL-2"})
    assert r.sf_id == "SF-140"  # fallback


@pytest.mark.asyncio
async def test_03_route_ok():
    with patch("app.llm._get_client") as gc:
        gc.return_value.messages.create = AsyncMock(
            return_value=_FakeMsg('{"action":"retry","reason":"timeout"}'))
        r = await route_failure({"ticket_key": "STOL-3"}, "timeout after 30s")
    assert isinstance(r, RouteDecision) and r.action == "retry"


@pytest.mark.asyncio
async def test_04_route_api_fallback():
    with patch("app.llm._get_client") as gc:
        gc.return_value.messages.create = AsyncMock(side_effect=RuntimeError("api down"))
        r = await route_failure({"ticket_key": "STOL-4"}, "boom")
    assert r.action == "escalate"


@pytest.mark.asyncio
async def test_05_summarize_ok():
    with patch("app.llm._get_client") as gc:
        gc.return_value.messages.create = AsyncMock(
            return_value=_FakeMsg('{"text":"STOL-5 went to done"}'))
        r = await summarize_state_change({"state": "running"},
                                          {"state": "done", "ticket_key": "STOL-5"})
    assert isinstance(r, Summary) and "STOL-5" in r.text


# --- intake loop -------------------------------------------------------
@pytest.mark.asyncio
async def test_06_intake_dispatches_pending():
    rows = [{"ticket_key": "STOL-10", "state": "pending", "priority": "High"}]
    r, _ = _runner(rows)
    await r.intake()
    r.pool.dispatch.assert_awaited_once()


@pytest.mark.asyncio
async def test_07_intake_respects_kill_switch(tmp_path):
    p = tmp_path / "paused"
    p.write_text("")
    rows = [{"ticket_key": "STOL-11", "state": "pending"}]
    r, _ = _runner(rows, kill_path=str(p))
    await r.intake()
    r.pool.dispatch.assert_not_awaited()


@pytest.mark.asyncio
async def test_08_intake_skips_when_no_worker():
    rows = [{"ticket_key": "STOL-12", "state": "pending"}]
    r, _ = _runner(rows)
    r.pool.pick_free = AsyncMock(return_value=None)
    await r.intake()
    r.pool.dispatch.assert_not_awaited()


# --- watch loop --------------------------------------------------------
@pytest.mark.asyncio
async def test_09_watch_releases_stale():
    rows = [{"ticket_key": "STOL-20", "state": "running"}]
    r, s = _runner(rows)
    r.state.get_lease = AsyncMock(return_value={"worker": "w", "ts": time.time() - s.task_stale_seconds - 100})
    await r.watch()
    r.state.release_lease.assert_awaited_once_with("STOL-20")


@pytest.mark.asyncio
async def test_10_watch_ignores_fresh():
    rows = [{"ticket_key": "STOL-21", "state": "running"}]
    r, _ = _runner(rows)
    r.state.get_lease = AsyncMock(return_value={"worker": "w", "ts": time.time()})
    await r.watch()
    r.state.release_lease.assert_not_awaited()


# --- dod loop ----------------------------------------------------------
class _FakeResp:
    def __init__(self, code, body): self.status_code, self._b = code, body
    def json(self): return self._b


@pytest.mark.asyncio
async def test_11_dod_approved_releases():
    rows = [{"ticket_key": "STOL-30", "state": "done_pending_dod"}]
    r, _ = _runner(rows)
    with patch("app.loops.httpx.AsyncClient") as C:
        C.return_value.__aenter__.return_value.post = AsyncMock(
            return_value=_FakeResp(200, {"decision": "APPROVED"}))
        await r.dod()
    r.state.release_lease.assert_awaited()


@pytest.mark.asyncio
async def test_12_dod_missing_does_not_release():
    rows = [{"ticket_key": "STOL-31", "state": "done_pending_dod"}]
    r, _ = _runner(rows)
    with patch("app.loops.httpx.AsyncClient") as C:
        C.return_value.__aenter__.return_value.post = AsyncMock(
            return_value=_FakeResp(200, {"decision": "MISSING"}))
        await r.dod()
    r.state.release_lease.assert_not_awaited()


# --- retry loop --------------------------------------------------------
@pytest.mark.asyncio
async def test_13_retry_requeues_with_retry_action():
    rows = [{"ticket_key": "STOL-40", "state": "failed"}]
    r, _ = _runner(rows)
    with patch("app.loops.route_failure",
                new=AsyncMock(return_value=RouteDecision(action="retry", reason="x"))):
        await r.retry()
    r.state.bump_retry.assert_awaited_once_with("STOL-40")


@pytest.mark.asyncio
async def test_14_retry_stops_after_max():
    rows = [{"ticket_key": "STOL-41", "state": "failed"}]
    r, _ = _runner(rows)
    r.state.get_retry = AsyncMock(return_value=99)
    await r.retry()
    r.state.bump_retry.assert_not_awaited()


# --- circuit breaker ---------------------------------------------------
@pytest.mark.asyncio
async def test_15_circuit_breaker_pauses_intake():
    rows = [{"ticket_key": "STOL-50", "state": "pending"}]
    r, _ = _runner(rows)
    r.state.failure_rate = AsyncMock(return_value=(0.9, 100))
    await r.intake()
    r.pool.dispatch.assert_not_awaited()
