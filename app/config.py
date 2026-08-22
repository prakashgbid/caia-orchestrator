"""Config — all knobs env-driven, sane defaults, no secrets in code.

Anthropic API key, Redis password, and the Postgres DSN password are all
fetched at boot from Vault (KV-v2) via `caia-vault-client`. Bootstrap tuple
(VAULT_ADDR + VAULT_ROLE_ID/VAULT_SECRET_ID, or VAULT_TOKEN) is the ONLY
credential allowed in env per [[all-credentials-in-vault]].
"""
from __future__ import annotations
import logging
import os
import time
from functools import lru_cache

from caia_vault_client import VaultClient, VaultError
from pydantic_settings import BaseSettings, SettingsConfigDict

log = logging.getLogger("orch.config")


def _vault_client() -> VaultClient | None:
    """Build a VaultClient from bootstrap env vars, or None if unconfigured.

    caia-vault-client only supports AppRole login. A raw VAULT_TOKEN
    (used in some local/dev setups) is handled as a pre-seeded token so
    both auth styles keep working without a second code path.
    """
    addr = os.environ.get("VAULT_ADDR", "http://stolution-vault:8200")
    role_id = os.environ.get("VAULT_ROLE_ID") or os.environ.get("ROLE_ID", "")
    secret_id = os.environ.get("VAULT_SECRET_ID") or os.environ.get("SECRET_ID", "")
    token = os.environ.get("VAULT_TOKEN", "")
    if not (role_id and secret_id) and not token:
        return None
    vc = VaultClient(addr=addr, role_id=role_id, secret_id=secret_id)
    if token and not (role_id and secret_id):
        # Pre-seed the cached token so _ensure_token() skips AppRole login.
        vc._token = token  # noqa: SLF001 (no public setter in v0.1.0 API)
        vc._token_ts = time.time()  # noqa: SLF001
    return vc


def _resolve_anthropic_key() -> str:
    """Env override wins (bootstrap only); otherwise Vault fetch."""
    if k := os.environ.get("ORCH_ANTHROPIC_API_KEY"):
        return k
    vc = _vault_client()
    if vc is None:
        log.error("no VAULT_TOKEN and no AppRole creds; anthropic key unresolved")
        return ""
    for path in (
        os.environ.get("ANTHROPIC_VAULT_PATH", "secret/data/thivaan/anthropic/api-key"),
        "secret/data/stolution/prod/ai",
    ):
        try:
            data = vc.read_kv2(path)
        except VaultError as e:
            log.warning("vault read %s failed: %s", path, e)
            continue
        key = (data.get("anthropic_api_key") or data.get("api_key")
               or data.get("value") or "")
        if key:
            log.info("anthropic key resolved from vault path=%s", path)
            return key
    log.error("anthropic key not found in any known vault path")
    return ""


def _resolve_redis_url(default_url: str) -> str:
    """If ORCH_REDIS_URL lacks a password, inject one from Vault."""
    from urllib.parse import urlparse, urlunparse
    u = urlparse(default_url)
    if u.password or u.username:
        return default_url
    vc = _vault_client()
    if vc is None:
        return default_url
    try:
        pw = vc.read_kv2_field("secret/data/stolution/prod/cache", "password", default="")
    except VaultError as e:
        log.warning("vault read redis password failed: %s", e)
        return default_url
    if not pw:
        return default_url
    netloc = f":{pw}@{u.hostname}"
    if u.port:
        netloc += f":{u.port}"
    return urlunparse((u.scheme, netloc, u.path, u.params, u.query, u.fragment))


def _resolve_pg_dsn(default_dsn: str) -> str:
    """If ORCH_PG_DSN lacks a password, inject one from Vault.

    No credential ever ships as a literal default in this OSS repo — the
    unauthenticated `default_dsn` (e.g. postgresql://user@host:5432/db)
    only works once a password is supplied via env or Vault.
    """
    from urllib.parse import urlparse, urlunparse
    u = urlparse(default_dsn)
    if u.password:
        return default_dsn
    vc = _vault_client()
    if vc is None:
        return default_dsn
    try:
        pw = vc.read_kv2_field("secret/data/stolution/prod/orch-pg", "password", default="")
    except VaultError as e:
        log.warning("vault read pg password failed: %s", e)
        return default_dsn
    if not pw:
        return default_dsn
    netloc = f"{u.username or 'stolution'}:{pw}@{u.hostname}"
    if u.port:
        netloc += f":{u.port}"
    return urlunparse((u.scheme, netloc, u.path, u.params, u.query, u.fragment))


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ORCH_", extra="ignore")

    matrix_view_url: str = "http://172.18.0.1:18732"
    dod_gate_url: str = "http://caia-dod-gate:9108"
    kafka_bootstrap: str = "stolution-kafka:9092"
    redis_url: str = "redis://stolution-redis:6379/12"

    worker_urls: str = ",".join(f"http://agent-worker-{i}:8000" for i in range(6))

    # STOL-1156A (2026-08-21): caia-slice dispatch path (real factory runs
    # SF-00..SF-105). When use_slice=True, intake() replaces the Haiku-worker
    # POST /task no-op with a POST /api/runs against stolution-caia-slice.
    # CAIA-XXXX (2026-08-21): scaled caia-slice from 1 -> 5 replicas.
    # 8100-8103 collide with agent-worker-0..3 host ports, so replica ports
    # are 8099 (primary) + 8399,8400,8401,8402. slice_urls is the source of
    # truth; slice_url kept as a property for backward-compat call sites.
    slice_urls: str = "http://172.18.0.1:8099,http://172.18.0.1:8399,http://172.18.0.1:8400,http://172.18.0.1:8401,http://172.18.0.1:8402"
    use_slice: bool = True

    @property
    def slice_url_list(self) -> list[str]:
        return [u.strip() for u in self.slice_urls.split(",") if u.strip()]

    # Direct asyncpg to executor.matrix_task (same DB matrix-view reads).
    # No credential lives here by default (see _resolve_pg_dsn) — set
    # ORCH_PG_DSN with an embedded password, or configure Vault so the
    # password is injected at boot from secret/stolution/prod/orch-pg.
    pg_dsn: str = "postgresql://stolution@172.18.0.1:5432/orch"
    slice_cost_cap_usd_per_ticket: float = 1.0

    intake_interval: int = 30
    watch_interval: int = 15
    dod_interval: int = 30
    retry_interval: int = 300
    report_interval: int = 900

    task_stale_seconds: int = 3600
    # STOL-1210: Postgres dispatch lock (payload.lease_expires_at) TTL.
    # Distinct from Redis lease so operators can tune independently.
    dispatch_lease_seconds: int = 1800
    reaper_interval: int = 60
    dispatch_timeout_seconds: int = 5
    healthz_slack: float = 2.0

    kill_switch_path: str = "/tmp/autofactory.paused"
    llm_hourly_cost_cap_usd: float = 3.0
    breaker_failure_rate: float = 0.30
    breaker_window_seconds: int = 900
    max_dispatches_per_intake: int = 6
    max_retries: int = 3

    anthropic_api_key: str = ""
    llm_model_classify: str = "claude-sonnet-4-5"
    llm_model_route: str = "claude-haiku-4-5"
    llm_model_summarize: str = "claude-haiku-4-5"

    log_level: str = "INFO"
    service_name: str = "caia-orchestrator"


@lru_cache
def get_settings() -> Settings:
    s = Settings()
    if not s.anthropic_api_key:
        s.anthropic_api_key = _resolve_anthropic_key()
    s.redis_url = _resolve_redis_url(s.redis_url)
    s.pg_dsn = _resolve_pg_dsn(s.pg_dsn)
    return s
