"""Reference example: migrating caia-orchestrator's LLM leaves from the
in-app Anthropic-direct caller (app/llm.py) onto the shared
caia-ai-decision-sdk (python/caia-ai-decision-sdk, STOL-1139).

Not wired into app/loops.py yet -- app/llm.py is under active concurrent
edit as of this writing, so this file is left as a standalone, runnable
reference rather than replacing it in place (avoids a destructive
concurrent-edit collision on a live in-flight file). Fast-follow: once
app/llm.py's current change lands, replace its three leaf functions with
the calls below and delete this file.

Mapping from app/llm.py's ad-hoc schemas to the SDK's registered ones:
  classify_ticket(payload)        -> decide("classify_ticket", {...})
    NOTE: SDK's TicketClassification adds a required `reasoning: str`
    field that app/llm.py's Classification does not have -- callers must
    either use the extra field or pass schema=Classification explicitly.
  route_failure(payload, err)     -> decide("route_failure", {...})
    Schema is identical (action, reason).
  summarize_state_change(a, b)    -> decide("summarize_change", {...})
    NOTE: SDK's SummarizeChange uses `summary`, not `text` -- update the
    one caller in app/loops.py that reads `.text` to read `.summary`.
"""
from __future__ import annotations

from caia_ai_decision import decide
from caia_ai_decision.schemas import RouteFailure, SummarizeChange, TicketClassification


def classify_ticket_via_sdk(payload: dict) -> TicketClassification:
    context = {
        "key": payload.get("ticket_key"),
        "summary": payload.get("summary"),
        "issuetype": payload.get("issuetype"),
        "labels": payload.get("labels", []),
    }
    return decide("classify_ticket", context)


def route_failure_via_sdk(payload: dict, error_log: str) -> RouteFailure:
    context = {
        "ticket": payload.get("ticket_key"),
        "attempt": payload.get("retry_count", 0),
        "error_tail": error_log[-2000:],
    }
    return decide("route_failure", context)


def summarize_state_change_via_sdk(before: dict, after: dict) -> SummarizeChange:
    context = {"before": before, "after": after}
    return decide("summarize_change", context)
