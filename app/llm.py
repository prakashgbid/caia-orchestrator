"""LLM leaf decisions — the ONLY place we call an LLM.

Everything else in this service is deterministic code.
Each function:
  - deterministic prompt template with `cache_control` on the system block
  - structured JSON output validated by Pydantic
  - 3x retry on JSON parse failure (temperature bumped tiny)
  - hard code-defined fallback if LLM fails all 3
  - audit trail: publish {prompt, response, cost} to caia.llm.decisions

Anthropic Messages API is used directly (LiteLLM proxy not deployed on
this host today — same fallback pattern used by agent-worker-pool). If a
LiteLLM proxy shows up later, swap the base_url in one place; the shape
of the call is identical.
"""
from __future__ import annotations
import json
import logging
import time
from typing import Any, Literal

from anthropic import AsyncAnthropic
from pydantic import BaseModel, ValidationError

from .config import get_settings
from .metrics import DECISIONS, LLM_COST_USD

log = logging.getLogger("orch.llm")

# --- pricing (per-1M tokens, static table; conservative overestimate to
# keep our cost-cap honest even between price updates)
_PRICE = {
    "claude-sonnet-4-5": (3.0, 15.0),
    "claude-haiku-4-5":  (1.0,  5.0),
}


def _cost(model: str, in_tok: int, out_tok: int) -> float:
    p_in, p_out = _PRICE.get(model, (5.0, 25.0))
    return (in_tok / 1_000_000) * p_in + (out_tok / 1_000_000) * p_out


# ------------- schemas ------------------------------------------------

class Classification(BaseModel):
    sf_id: str
    confidence: float


class RouteDecision(BaseModel):
    action: Literal["retry", "escalate", "abandon"]
    reason: str


class Summary(BaseModel):
    text: str


# ------------- shared caller ------------------------------------------

_client: AsyncAnthropic | None = None


def _get_client() -> AsyncAnthropic:
    global _client
    if _client is None:
        s = get_settings()
        _client = AsyncAnthropic(api_key=s.anthropic_api_key or "missing")
    return _client


async def _call_llm(
    model: str,
    system: str,
    user: str,
    schema: type[BaseModel],
    fallback: BaseModel,
    dtype: str,
    kafka_pub=None,
    state=None,
    max_tokens: int = 256,
) -> tuple[BaseModel, dict[str, Any]]:
    """Deterministic caller; returns (parsed, meta)."""
    # cost cap enforcement
    if state is not None:
        s = get_settings()
        spent = await state.hourly_llm_cost()
        if spent >= s.llm_hourly_cost_cap_usd:
            DECISIONS.labels(dtype, "cost_capped").inc()
            log.warning("llm cost cap hit (%.4f USD/hr) -> fallback", spent)
            return fallback, {"cost_capped": True}

    client = _get_client()
    last_err: str | None = None
    total_cost = 0.0
    for attempt in range(3):
        try:
            resp = await client.messages.create(
                model=model,
                max_tokens=max_tokens,
                temperature=0.0 + attempt * 0.05,
                system=[{
                    "type": "text",
                    "text": system,
                    "cache_control": {"type": "ephemeral"},
                }],
                messages=[{"role": "user", "content": user}],
            )
            text = "".join(
                b.text for b in resp.content if getattr(b, "type", "") == "text"
            ).strip()
            # strip ```json fences if present
            if text.startswith("```"):
                text = text.strip("`")
                if text.startswith("json"):
                    text = text[4:]
                text = text.strip()
            data = json.loads(text)
            parsed = schema.model_validate(data)
            in_tok = resp.usage.input_tokens
            out_tok = resp.usage.output_tokens
            cost = _cost(model, in_tok, out_tok)
            total_cost += cost
            LLM_COST_USD.labels(dtype).inc(cost)
            DECISIONS.labels(dtype, "ok").inc()
            meta = {
                "attempt": attempt,
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "cost_usd": cost,
                "model": model,
            }
            if state is not None:
                await state.add_llm_cost(cost)
            if kafka_pub is not None:
                await kafka_pub.publish("caia.llm.decisions", {
                    "type": dtype, "model": model,
                    "system": system[:1000],
                    "user": user[:2000],
                    "response": parsed.model_dump(),
                    "meta": meta,
                    "ts": time.time(),
                })
            return parsed, meta
        except (json.JSONDecodeError, ValidationError) as e:
            last_err = f"parse:{e}"
            log.info("llm parse fail attempt=%d dtype=%s err=%s", attempt, dtype, e)
        except Exception as e:  # network/auth
            last_err = f"api:{type(e).__name__}:{e}"
            log.warning("llm api fail attempt=%d dtype=%s err=%s", attempt, dtype, e)

    DECISIONS.labels(dtype, "fallback").inc()
    if kafka_pub is not None:
        await kafka_pub.publish("caia.llm.decisions", {
            "type": dtype, "model": model, "result": "fallback",
            "error": last_err, "ts": time.time(),
        })
    return fallback, {"fallback": True, "error": last_err}


# ------------- public leaf functions ---------------------------------

_CLASSIFY_SYSTEM = """You classify Jira tickets to CAIA microfactories (SF-##).
Return ONLY a JSON object: {"sf_id":"SF-XX","confidence":0.0-1.0}.
Common ids: SF-30 (code impl), SF-40 (test), SF-70 (doc), SF-91 (executor),
SF-105 (DoD), SF-140 (unknown/manual). Choose SF-140 if unclear."""


async def classify_ticket(payload: dict, kafka_pub=None, state=None) -> Classification:
    s = get_settings()
    prompt = json.dumps({
        "key": payload.get("ticket_key"),
        "summary": payload.get("summary"),
        "issuetype": payload.get("issuetype"),
        "labels": payload.get("labels", []),
    })[:2000]
    result, _ = await _call_llm(
        s.llm_model_classify, _CLASSIFY_SYSTEM, prompt,
        Classification, Classification(sf_id="SF-140", confidence=0.0),
        "classify_ticket", kafka_pub, state,
    )
    return result  # type: ignore[return-value]


_ROUTE_SYSTEM = """You decide what to do with a failed CAIA ticket run.
Return ONLY: {"action":"retry|escalate|abandon","reason":"..."}.
retry: transient (network/timeout/rate-limit).
escalate: needs human triage (assertion failure, ambiguity).
abandon: known-broken deps that will never succeed."""


async def route_failure(payload: dict, error_log: str,
                         kafka_pub=None, state=None) -> RouteDecision:
    s = get_settings()
    prompt = json.dumps({"ticket": payload.get("ticket_key"),
                         "attempt": payload.get("retry_count", 0),
                         "error_tail": error_log[-2000:]})
    result, _ = await _call_llm(
        s.llm_model_route, _ROUTE_SYSTEM, prompt,
        RouteDecision,
        RouteDecision(action="escalate", reason="llm_unavailable_fallback"),
        "route_failure", kafka_pub, state, max_tokens=128,
    )
    return result  # type: ignore[return-value]


_SUMMARY_SYSTEM = """One-sentence plain-English summary of a state change.
Return ONLY: {"text":"..."} (<= 140 chars)."""


async def summarize_state_change(before: dict, after: dict,
                                  kafka_pub=None, state=None) -> Summary:
    s = get_settings()
    prompt = json.dumps({"before": before, "after": after})[:1500]
    result, _ = await _call_llm(
        s.llm_model_summarize, _SUMMARY_SYSTEM, prompt,
        Summary,
        Summary(text=f"{after.get('ticket_key','?')}: "
                     f"{before.get('state','?')} -> {after.get('state','?')}"),
        "summarize_state_change", kafka_pub, state, max_tokens=80,
    )
    return result  # type: ignore[return-value]
