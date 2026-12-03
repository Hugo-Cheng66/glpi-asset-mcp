from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off")


def _env_int(name: str, default: int, *, minimum: int | None = None) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        val = default
    else:
        val = int(raw.strip())
    if minimum is not None and val < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {val}")
    return val


@dataclass(frozen=True)
class Settings:
    glpi_base_url: str
    glpi_app_token: str | None
    glpi_user_token: str | None
    glpi_username: str | None
    glpi_password: str | None
    reports_dir: Path
    request_timeout_seconds: int
    ca_bundle: str | None = None
    verify_ssl: bool = True
    # Cache DSNs are intentionally distinct env vars so read-only MCP cannot
    # accidentally inherit sync-worker's read-write credentials.
    asset_cache_dsn_ro: str | None = None
    asset_cache_dsn_rw: str | None = None
    # Sync worker throttle & backoff controls
    sync_interval_seconds: int = 1800
    sync_batch_size: int = 200
    sync_batch_sleep: int = 2
    sync_relational_batch_size: int = 2000
    sync_relational_sleep: float = 0.0
    sync_software_interval_seconds: int = 7200
    sync_max_backoff_seconds: int = 300
    sync_rate_limit_backoff_base_seconds: int = 30
    sync_rate_limit_max_consecutive: int = 3
    sync_metrics_port: int = 9101
    # Response & freshness guards
    max_response_bytes: int = 20480
    stale_lag_seconds: int = 3600
    upstream_probe_ttl_seconds: int = 15
    upstream_throttle_sleep_seconds: float = 0.05
    enable_selftest: bool = True
    enable_legacy_raw: bool = False

    @classmethod
    def from_env(cls) -> "Settings":
        base_url = os.environ.get("GLPI_BASE_URL", "").strip().rstrip("/")
        reports_dir = Path(os.environ.get("GLPI_REPORTS_DIR", "reports")).resolve()
        timeout = _env_int("GLPI_REQUEST_TIMEOUT_SECONDS", 60, minimum=1)
        # Support both SYNC_BATCH_SLEEP and SYNC_SLEEP_SECONDS (strict int parsing).
        raw_sleep = (
            os.environ.get("SYNC_BATCH_SLEEP", "").strip()
            or os.environ.get("SYNC_SLEEP_SECONDS", "").strip()
            or "2"
        )
        sync_sleep = int(raw_sleep)
        if sync_sleep < 0:
            raise ValueError(f"SYNC_BATCH_SLEEP must be >= 0, got {sync_sleep}")
        throttle_raw = os.environ.get("GLPI_UPSTREAM_THROTTLE_SECONDS", "0.05").strip()
        throttle_sleep = max(0.0, float(throttle_raw)) if throttle_raw else 0.05
        rel_sleep_raw = os.environ.get("SYNC_RELATIONAL_SLEEP", "0").strip()
        rel_sleep = max(0.0, float(rel_sleep_raw)) if rel_sleep_raw else 0.0

        return cls(
            glpi_base_url=base_url,
            glpi_app_token=os.environ.get("GLPI_APP_TOKEN") or None,
            glpi_user_token=os.environ.get("GLPI_USER_TOKEN") or None,
            glpi_username=os.environ.get("GLPI_USERNAME") or None,
            glpi_password=os.environ.get("GLPI_PASSWORD") or None,
            reports_dir=reports_dir,
            request_timeout_seconds=timeout,
            ca_bundle=os.environ.get("GLPI_CA_BUNDLE") or None,
            verify_ssl=_env_bool("GLPI_VERIFY_SSL", True),
            asset_cache_dsn_ro=os.environ.get("ASSET_CACHE_DSN_RO", "").strip() or None,
            asset_cache_dsn_rw=os.environ.get("ASSET_CACHE_DSN", "").strip() or None,
            sync_interval_seconds=_env_int("SYNC_INTERVAL_SECONDS", 1800, minimum=30),
            sync_batch_size=_env_int("SYNC_BATCH_SIZE", 200, minimum=1),
            sync_batch_sleep=sync_sleep,
            sync_relational_batch_size=_env_int("SYNC_RELATIONAL_BATCH_SIZE", 2000, minimum=100),
            sync_relational_sleep=rel_sleep,
            sync_software_interval_seconds=_env_int("SYNC_SOFTWARE_INTERVAL_SECONDS", 7200, minimum=0),
            sync_max_backoff_seconds=_env_int("SYNC_MAX_BACKOFF_SECONDS", 300, minimum=5),
            sync_rate_limit_backoff_base_seconds=_env_int("SYNC_RATE_LIMIT_BACKOFF_BASE_SECONDS", 30, minimum=1),
            sync_rate_limit_max_consecutive=_env_int("SYNC_RATE_LIMIT_MAX_CONSECUTIVE", 3, minimum=1),
            sync_metrics_port=_env_int("SYNC_METRICS_PORT", 9101, minimum=1),
            max_response_bytes=_env_int("GLPI_MAX_RESPONSE_BYTES", 20480, minimum=2048),
            stale_lag_seconds=_env_int("GLPI_STALE_LAG_SECONDS", 3600, minimum=60),
            upstream_probe_ttl_seconds=_env_int("GLPI_UPSTREAM_PROBE_TTL_SECONDS", 15, minimum=1),
            upstream_throttle_sleep_seconds=throttle_sleep,
            enable_selftest=_env_bool("GLPI_ENABLE_SELFTEST", True),
            enable_legacy_raw=_env_bool("GLPI_ENABLE_LEGACY_RAW", False),
        )

    def validate(self) -> None:
        if not self.glpi_base_url:
            raise ValueError("GLPI_BASE_URL is required")
        if not self.glpi_user_token and not (self.glpi_username and self.glpi_password):
            raise ValueError("Set GLPI_USER_TOKEN, or set GLPI_USERNAME and GLPI_PASSWORD")
