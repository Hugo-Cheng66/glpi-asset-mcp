from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timezone
from typing import Any

META_FIELDS = (
    "source",
    "source_watermark",
    "last_completed_at",
    "lag_seconds",
    "entity_coverage",
    "stale",
    "warning",
)

ALL_ENTITIES = ("computer", "net_device", "software", "net_iface", "disk")


def utc_iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_meta(
    *,
    source: str,
    source_watermark: str | None = None,
    last_completed_at: str | None = None,
    lag_seconds: int | None = None,
    entity_coverage: dict[str, str] | None = None,
    stale: bool = False,
    warning: str | None = None,
) -> dict[str, Any]:
    """Build the canonical 7-field meta object required on every tool response."""
    return {
        "source": source,
        "source_watermark": source_watermark,
        "last_completed_at": last_completed_at,
        "lag_seconds": lag_seconds,
        "entity_coverage": dict(entity_coverage) if entity_coverage is not None else {},
        "stale": bool(stale),
        "warning": warning,
    }


def build_cache_state_and_meta(
    epoch: dict[str, Any] | None,
    *,
    stale_lag_seconds: int = 3600,
    upstream_ok: bool = True,
    upstream_reason: str | None = None,
    now: datetime | None = None,
) -> tuple[str, dict[str, Any]]:
    """Derive 4-state cache status ('initializing'|'unavailable'|'partial'|'ok') and meta."""
    now_dt = now or datetime.now(timezone.utc)
    if epoch is None:
        return (
            "initializing",
            make_meta(
                source="none",
                source_watermark=None,
                last_completed_at=None,
                lag_seconds=None,
                entity_coverage={},
                stale=True,
                warning="Asset cache is initializing (first sync cycle has not completed yet).",
            ),
        )

    last_completed: datetime = epoch["last_completed_at"]
    source_watermark: datetime = epoch["source_watermark"]
    if last_completed.tzinfo is None:
        last_completed = last_completed.replace(tzinfo=timezone.utc)
    if source_watermark.tzinfo is None:
        source_watermark = source_watermark.replace(tzinfo=timezone.utc)

    lag_seconds = max(0, int((now_dt - last_completed).total_seconds()))
    entities_ok = int(epoch.get("entities_ok", 0))
    entities_total = int(epoch.get("entities_total", len(ALL_ENTITIES)))
    coverage = {
        ent: ("ok" if idx < entities_ok else "stale")
        for idx, ent in enumerate(ALL_ENTITIES[: max(entities_total, 1)])
    }

    warnings: list[str] = []
    state = "ok"

    if entities_ok < entities_total:
        state = "partial"
        warnings.append(
            f"Partial cache sync ({entities_ok}/{entities_total} entities succeeded in last round)."
        )
    if lag_seconds > stale_lag_seconds:
        state = "partial"
        warnings.append(
            f"Cache lag is {lag_seconds}s (threshold {stale_lag_seconds}s); data may be stale."
        )
    if not upstream_ok:
        state = "partial"
        reason = f" ({upstream_reason})" if upstream_reason else ""
        warnings.append(
            f"GLPI upstream is currently unreachable{reason}; serving cached snapshot."
        )

    stale = state != "ok"
    return (
        state,
        make_meta(
            source="cache",
            source_watermark=utc_iso(source_watermark),
            last_completed_at=utc_iso(last_completed),
            lag_seconds=lag_seconds,
            entity_coverage=coverage,
            stale=stale,
            warning=" ".join(warnings) if warnings else None,
        ),
    )


def build_upstream_meta(*, ok: bool, warning: str | None = None) -> dict[str, Any]:
    """Canonical meta for always-upstream tools (e.g. asset_full_details, D9)."""
    if ok:
        return make_meta(
            source="glpi",
            source_watermark=None,
            last_completed_at=None,
            lag_seconds=0,
            entity_coverage={},
            stale=False,
            warning=None,
        )
    return make_meta(
        source="glpi",
        source_watermark=None,
        last_completed_at=None,
        lag_seconds=None,
        entity_coverage={},
        stale=True,
        warning=warning or "GLPI upstream unavailable; asset_full_details does not fall back to cache.",
    )


def make_error_response(
    *,
    code: str,
    message: str,
    meta: dict[str, Any],
    state: str = "unavailable",
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Structured error response that ALWAYS includes 7-field meta with stale=True and warning."""
    fixed_meta = dict(meta)
    fixed_meta["stale"] = True
    if not fixed_meta.get("warning"):
        fixed_meta["warning"] = message
    resp: dict[str, Any] = {
        "ok": False,
        "state": state,
        "error": {
            "code": code,
            "message": message,
        },
        "meta": fixed_meta,
    }
    if details:
        resp["error"]["details"] = details
    return resp


def _json_size_bytes(obj: Any) -> int:
    return len(json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def enforce_response_budget(payload: dict[str, Any], max_bytes: int = 20480) -> dict[str, Any]:
    """Guarantee every tool response stays <= max_bytes (20 KB default) to protect LLM context."""
    if _json_size_bytes(payload) <= max_bytes:
        return payload

    out = json.loads(json.dumps(payload, ensure_ascii=False))
    trimmed = False

    # 1. Drop redundant markdown_preview first if preview list already exists
    if "markdown_preview" in out and "preview" in out and _json_size_bytes(out) > max_bytes:
        out["markdown_preview"] = "(truncated to fit 20KB response budget; see preview rows and report file)"
        trimmed = True

    # 2. Progressively shrink top-level list collections
    for key in ("items", "agents", "preview", "matched_computers", "software", "networks", "storage"):
        val = out.get(key)
        if not isinstance(val, list) or not val:
            continue
        while len(val) > 1 and _json_size_bytes(out) > max_bytes:
            new_len = max(1, len(val) // 2)
            val = val[:new_len]
            out[key] = val
            trimmed = True
        if len(val) == 1 and _json_size_bytes(out) > max_bytes:
            out[key] = []
            trimmed = True

    # 3. Shrink nested software/networks/storage under 'asset' (e.g. asset_full_details)
    asset = out.get("asset")
    if isinstance(asset, dict) and _json_size_bytes(out) > max_bytes:
        for subkey in ("raw", "software", "networks", "storage"):
            if subkey == "raw" and "raw" in asset:
                asset.pop("raw", None)
                trimmed = True
                if _json_size_bytes(out) <= max_bytes:
                    break
                continue
            subval = asset.get(subkey)
            if isinstance(subval, list) and subval:
                orig_len = len(subval)
                while len(subval) > 1 and _json_size_bytes(out) > max_bytes:
                    subval = subval[: max(1, len(subval) // 2)]
                    asset[subkey] = subval
                    trimmed = True
                if len(subval) < orig_len:
                    asset[f"{subkey}_total"] = orig_len
                    asset[f"{subkey}_truncated"] = True

    if trimmed:
        out["truncated"] = True
        for list_key in ("items", "agents", "preview"):
            if isinstance(out.get(list_key), list):
                out["returned"] = len(out[list_key])
                break
        if isinstance(out.get("summary"), dict) and isinstance(out.get("agents"), list):
            out["summary"]["returned"] = len(out["agents"])
        out["truncation_note"] = (
            f"Response trimmed to stay within {max_bytes}-byte context budget. "
            "Narrow your filter or use a report tool for full export."
        )

    return out


def log_tool_audit(
    *,
    tool: str,
    params: dict[str, Any],
    ok: bool,
    state: str,
    latency_ms: int,
    error_code: str | None = None,
    interactive: bool = True,
) -> None:
    """Emit structured single-line JSON audit record to stderr without secrets."""
    canonical = json.dumps(params, sort_keys=True, ensure_ascii=False, default=str)
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    record = {
        "ts": utc_iso(datetime.now(timezone.utc)),
        "source": "glpi-asset-mcp",
        "tool": tool,
        "params_digest": digest,
        "ok": ok,
        "state": state,
        "error_code": error_code,
        "interactive": interactive,
        "latency_ms": latency_ms,
    }
    print(json.dumps(record, ensure_ascii=False), file=sys.stderr, flush=True)
