from __future__ import annotations

import contextvars
import json
import mimetypes
import os
import threading
import time
from pathlib import Path
from typing import Annotated, Any, Literal

import uvicorn
from mcp.server.mcpserver import MCPServer
from pydantic import Field

from .cache_store import AssetCacheStore, CacheUnavailableError
from .config import Settings
from .glpi_client import GlpiClient, GlpiError, normalize_asset
from .meta import (
    build_cache_state_and_meta,
    build_upstream_meta,
    enforce_response_budget,
    log_tool_audit,
    make_error_response,
    make_meta,
)
from .reports import cleanup_expired_reports
from .server import McpServer as LegacyToolService

# Per-request interactivity flag set by ASGI wrapper from X-MCP-Interactive header
_INTERACTIVE_CTX: contextvars.ContextVar[bool] = contextvars.ContextVar("mcp_interactive", default=True)


class UpstreamProbeCache:
    """Short-TTL upstream GLPI liveness probe for honest stale signaling during outages."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._lock = threading.Lock()
        self._checked_at: float = 0.0
        self._ok: bool = True
        self._reason: str | None = None

    def check(self, *, force: bool = False) -> tuple[bool, str | None]:
        if not self.settings.glpi_base_url:
            return False, "GLPI_BASE_URL not configured"
        now = time.monotonic()
        with self._lock:
            if not force and (now - self._checked_at) < self.settings.upstream_probe_ttl_seconds:
                return self._ok, self._reason
            try:
                client = GlpiClient(self.settings)
                ok, reason = client.probe_upstream(timeout=3.0)
            except Exception as exc:
                ok, reason = False, str(exc)
            self._ok = ok
            self._reason = reason
            self._checked_at = time.monotonic()
            return ok, reason


class AssetToolService:
    """Cache-first MCP service with canonical 4-state meta, 20KB budget, and D9 upstream details."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or Settings.from_env()
        cleanup_expired_reports(self.settings.reports_dir)
        self.cache = AssetCacheStore(self.settings.asset_cache_dsn_ro) if self.settings.asset_cache_dsn_ro else None
        self.probe = UpstreamProbeCache(self.settings)
        self._legacy = LegacyToolService(self.settings)

    def _run_cached_tool(
        self,
        tool_name: str,
        params: dict[str, Any],
        cache_fn,
        legacy_fn,
    ) -> dict[str, Any]:
        t0 = time.monotonic()
        interactive = _INTERACTIVE_CTX.get()

        # Mode A: Cache-backed (production / gateway standard path)
        if self.cache is not None:
            try:
                epoch = self.cache.get_sync_epoch()
            except CacheUnavailableError as exc:
                resp = make_error_response(
                    code="cache_unavailable",
                    message=str(exc),
                    meta=make_meta(source="none", stale=True, warning=str(exc)),
                    state="unavailable",
                )
                log_tool_audit(
                    tool=tool_name, params=params, ok=False, state="unavailable",
                    latency_ms=int((time.monotonic() - t0) * 1000), error_code="cache_unavailable",
                    interactive=interactive,
                )
                return resp

            upstream_ok, upstream_reason = self.probe.check()
            state, meta = build_cache_state_and_meta(
                epoch,
                stale_lag_seconds=self.settings.stale_lag_seconds,
                upstream_ok=upstream_ok,
                upstream_reason=upstream_reason,
            )

            if state == "initializing":
                resp = make_error_response(
                    code="cache_initializing",
                    message="Asset cache has not completed its first sync yet; retry shortly.",
                    meta=meta,
                    state="initializing",
                )
                log_tool_audit(
                    tool=tool_name, params=params, ok=False, state="initializing",
                    latency_ms=int((time.monotonic() - t0) * 1000), error_code="cache_initializing",
                    interactive=interactive,
                )
                return resp

            # Automated callers (X-MCP-Interactive: 0) reject stale snapshots by contract unless selftest
            if meta["stale"] and not interactive:
                resp = make_error_response(
                    code="stale_data_rejected",
                    message=meta.get("warning") or "Cached data is stale; rejected for non-interactive caller.",
                    meta=meta,
                    state=state,
                )
                log_tool_audit(
                    tool=tool_name, params=params, ok=False, state=state,
                    latency_ms=int((time.monotonic() - t0) * 1000), error_code="stale_data_rejected",
                    interactive=interactive,
                )
                return resp

            try:
                data = cache_fn()
                result: dict[str, Any] = {"ok": True, "state": state, **data, "meta": meta}
                result = enforce_response_budget(result, self.settings.max_response_bytes)
                log_tool_audit(
                    tool=tool_name, params=params, ok=True, state=state,
                    latency_ms=int((time.monotonic() - t0) * 1000), interactive=interactive,
                )
                return result
            except ValueError as exc:
                resp = make_error_response(
                    code="invalid_argument",
                    message=str(exc),
                    meta=meta,
                    state=state,
                )
                log_tool_audit(
                    tool=tool_name, params=params, ok=False, state=state,
                    latency_ms=int((time.monotonic() - t0) * 1000), error_code="invalid_argument",
                    interactive=interactive,
                )
                return resp
            except CacheUnavailableError as exc:
                resp = make_error_response(
                    code="cache_unavailable",
                    message=str(exc),
                    meta=make_meta(source="none", stale=True, warning=str(exc)),
                    state="unavailable",
                )
                log_tool_audit(
                    tool=tool_name, params=params, ok=False, state="unavailable",
                    latency_ms=int((time.monotonic() - t0) * 1000), error_code="cache_unavailable",
                    interactive=interactive,
                )
                return resp
            except Exception as exc:
                resp = make_error_response(
                    code="internal_error",
                    message=str(exc),
                    meta=meta,
                    state="unavailable",
                )
                log_tool_audit(
                    tool=tool_name, params=params, ok=False, state="unavailable",
                    latency_ms=int((time.monotonic() - t0) * 1000), error_code="internal_error",
                    interactive=interactive,
                )
                return resp

        # Mode B: Direct upstream fallback when ASSET_CACHE_DSN_RO is not configured
        try:
            data = legacy_fn()
            meta = build_upstream_meta(ok=True)
            result = {"ok": True, "state": "ok", **data, "meta": meta}
            result = enforce_response_budget(result, self.settings.max_response_bytes)
            log_tool_audit(
                tool=tool_name, params=params, ok=True, state="ok",
                latency_ms=int((time.monotonic() - t0) * 1000), interactive=interactive,
            )
            return result
        except GlpiError as exc:
            resp = make_error_response(
                code=exc.code,
                message=str(exc),
                meta=build_upstream_meta(ok=False, warning=str(exc)),
                state="unavailable",
            )
            log_tool_audit(
                tool=tool_name, params=params, ok=False, state="unavailable",
                latency_ms=int((time.monotonic() - t0) * 1000), error_code=exc.code,
                interactive=interactive,
            )
            return resp
        except Exception as exc:
            resp = make_error_response(
                code="internal_error",
                message=str(exc),
                meta=build_upstream_meta(ok=False, warning=str(exc)),
                state="unavailable",
            )
            log_tool_audit(
                tool=tool_name, params=params, ok=False, state="unavailable",
                latency_ms=int((time.monotonic() - t0) * 1000), error_code="internal_error",
                interactive=interactive,
            )
            return resp

    def asset_summary(self, args: dict[str, Any]) -> dict[str, Any]:
        return self._run_cached_tool(
            "asset_summary",
            args,
            lambda: self.cache.asset_summary(),  # type: ignore[union-attr]
            lambda: self._legacy.asset_summary(args),
        )

    def glpi_agent_list(self, args: dict[str, Any]) -> dict[str, Any]:
        return self._run_cached_tool(
            "glpi_agent_list",
            args,
            lambda: self.cache.glpi_agent_list(  # type: ignore[union-attr]
                query=args.get("query"),
                agent_version=args.get("agent_version"),
                inventory_source=args.get("inventory_source"),
                status=args.get("status"),
                stale_days=int(args.get("stale_days", 30)),
                limit=int(args.get("limit", 50)),
            ),
            lambda: self._legacy.glpi_agent_list({**args, "max_items": min(int(args.get("max_items", 300)), 300)}),
        )

    def asset_inventory_query(self, args: dict[str, Any]) -> dict[str, Any]:
        return self._run_cached_tool(
            "asset_inventory_query",
            args,
            lambda: self.cache.asset_inventory_query(  # type: ignore[union-attr]
                query=args.get("query"),
                os_family=args.get("os_family"),
                inventory_source=args.get("inventory_source"),
                ip=args.get("ip"),
                software=args.get("software"),
                limit=int(args.get("limit", 50)),
            ),
            lambda: self._legacy.asset_inventory_query({**args, "max_items": min(int(args.get("max_items", 300)), 300)}),
        )

    def asset_full_details(self, args: dict[str, Any]) -> dict[str, Any]:
        """Always-upstream live query (D9): NEVER falls back to cache when GLPI is down."""
        t0 = time.monotonic()
        interactive = _INTERACTIVE_CTX.get()
        asset_type = str(args.get("asset_type", "computer"))
        item_id = int(args["id"])
        include_raw = bool(args.get("include_raw", False))

        try:
            with GlpiClient(self.settings) as client:
                item = client.get_complete_item(asset_type, item_id)
            normalized = normalize_asset(item, asset_type, include_raw=include_raw)
            result = {
                "ok": True,
                "state": "ok",
                "asset": normalized,
                "meta": build_upstream_meta(ok=True),
            }
            result = enforce_response_budget(result, self.settings.max_response_bytes)
            log_tool_audit(
                tool="asset_full_details", params=args, ok=True, state="ok",
                latency_ms=int((time.monotonic() - t0) * 1000), interactive=interactive,
            )
            return result
        except GlpiError as exc:
            code = "upstream_unavailable" if exc.code in ("upstream_unavailable", "upstream_timeout") else exc.code
            resp = make_error_response(
                code=code,
                message=str(exc),
                meta=build_upstream_meta(
                    ok=False,
                    warning=f"GLPI upstream unavailable ({exc}); asset_full_details does not fall back to cache.",
                ),
                state="unavailable",
            )
            log_tool_audit(
                tool="asset_full_details", params=args, ok=False, state="unavailable",
                latency_ms=int((time.monotonic() - t0) * 1000), error_code=code, interactive=interactive,
            )
            return resp
        except Exception as exc:
            resp = make_error_response(
                code="upstream_unavailable",
                message=str(exc),
                meta=build_upstream_meta(
                    ok=False,
                    warning=f"GLPI upstream error ({exc}); asset_full_details does not fall back to cache.",
                ),
                state="unavailable",
            )
            log_tool_audit(
                tool="asset_full_details", params=args, ok=False, state="unavailable",
                latency_ms=int((time.monotonic() - t0) * 1000), error_code="upstream_unavailable",
                interactive=interactive,
            )
            return resp

    def software_inventory_query(self, args: dict[str, Any]) -> dict[str, Any]:
        return self._run_cached_tool(
            "software_inventory_query",
            args,
            lambda: self.cache.software_inventory_query(  # type: ignore[union-attr]
                query=args.get("query"),
                computer_query=args.get("computer_query"),
                os_family=args.get("os_family"),
                limit=int(args.get("limit", 50)),
            ),
            lambda: self._legacy.software_inventory_query({**args, "max_computers": min(int(args.get("max_computers", 300)), 300)}),
        )

    def software_inventory_report(self, args: dict[str, Any]) -> dict[str, Any]:
        return self._run_cached_tool(
            "software_inventory_report",
            args,
            lambda: self.cache.software_inventory_report(  # type: ignore[union-attr]
                reports_dir=self.settings.reports_dir,
                os_family=args.get("os_family"),
                query=args.get("query"),
                file_format=str(args.get("format", "xlsx")),
            ),
            lambda: self._legacy.software_inventory_report({**args, "max_computers": min(int(args.get("max_computers", 300)), 300)}),
        )

    def asset_inventory_report(self, args: dict[str, Any]) -> dict[str, Any]:
        return self._run_cached_tool(
            "asset_inventory_report",
            args,
            lambda: self.cache.asset_inventory_report(  # type: ignore[union-attr]
                reports_dir=self.settings.reports_dir,
                query=args.get("query"),
                os_family=args.get("os_family"),
                inventory_source=args.get("inventory_source"),
                file_format=str(args.get("format", "xlsx")),
                fields=args.get("fields"),
            ),
            lambda: self._legacy.asset_inventory_report({**args, "max_items": min(int(args.get("max_items", 300)), 300)}),
        )

    def network_device_report(self, args: dict[str, Any]) -> dict[str, Any]:
        return self._run_cached_tool(
            "network_device_report",
            args,
            lambda: self.cache.network_device_report(  # type: ignore[union-attr]
                reports_dir=self.settings.reports_dir,
                query=args.get("query"),
                file_format=str(args.get("format", "xlsx")),
                fields=args.get("fields"),
            ),
            lambda: self._legacy.network_device_report({**args, "max_items": min(int(args.get("max_items", 300)), 300)}),
        )

    def health_check(self) -> dict[str, Any]:
        """Diagnostic tool reporting cache freshness, GLPI upstream reachability, and reports dir status."""
        upstream_ok, upstream_reason = self.probe.check(force=True)
        reports_writable = False
        try:
            self.settings.reports_dir.mkdir(parents=True, exist_ok=True)
            probe_file = self.settings.reports_dir / ".health_probe"
            probe_file.write_text("ok", encoding="utf-8")
            probe_file.unlink(missing_ok=True)
            reports_writable = True
        except Exception:
            reports_writable = False

        if self.cache is not None:
            try:
                epoch = self.cache.get_sync_epoch()
                state, meta = build_cache_state_and_meta(
                    epoch,
                    stale_lag_seconds=self.settings.stale_lag_seconds,
                    upstream_ok=upstream_ok,
                    upstream_reason=upstream_reason,
                )
                return {
                    "ok": True,
                    "state": state,
                    "service": "glpi-asset-mcp",
                    "version": "0.2.0",
                    "cache_connected": True,
                    "upstream_glpi_reachable": upstream_ok,
                    "upstream_glpi_reason": upstream_reason,
                    "reports_dir_writable": reports_writable,
                    "meta": meta,
                }
            except CacheUnavailableError as exc:
                return make_error_response(
                    code="cache_unavailable",
                    message=str(exc),
                    meta=make_meta(source="none", stale=True, warning=str(exc)),
                    state="unavailable",
                )

        meta = build_upstream_meta(ok=upstream_ok, warning=upstream_reason)
        return {
            "ok": True,
            "state": "ok" if upstream_ok else "partial",
            "service": "glpi-asset-mcp",
            "version": "0.2.0",
            "cache_connected": False,
            "upstream_glpi_reachable": upstream_ok,
            "upstream_glpi_reason": upstream_reason,
            "reports_dir_writable": reports_writable,
            "meta": meta,
        }

    def run_meta_contract_selftest(self) -> dict[str, Any]:
        """Execute every registered tool with lightweight args for CI meta contract gate."""
        token = _INTERACTIVE_CTX.set(True)
        try:
            tools_out: dict[str, Any] = {}
            invocations = [
                ("asset_summary", lambda: self.asset_summary({})),
                ("glpi_agent_list", lambda: self.glpi_agent_list({"limit": 3})),
                ("asset_inventory_query", lambda: self.asset_inventory_query({"limit": 3})),
                ("asset_full_details", lambda: self.asset_full_details({"id": 1, "asset_type": "computer"})),
                ("software_inventory_query", lambda: self.software_inventory_query({"query": "python", "limit": 3})),
                ("software_inventory_report", lambda: self.software_inventory_report({"query": "python", "format": "csv"})),
                ("asset_inventory_report", lambda: self.asset_inventory_report({"query": "srv-lnx-0001", "format": "csv"})),
                ("network_device_report", lambda: self.network_device_report({"query": "net-sw-0001", "format": "csv"})),
                ("health_check", lambda: self.health_check()),
            ]
            for name, fn in invocations:
                res = fn()
                entry: dict[str, Any] = {
                    "ok": bool(res.get("ok")),
                    "state": res.get("state"),
                    "meta": res.get("meta"),
                }
                if res.get("error"):
                    entry["error"] = res["error"]
                tools_out[name] = entry
            return {"tools": tools_out}
        finally:
            _INTERACTIVE_CTX.reset(token)


service = AssetToolService()
try:
    from mcp.server.transport_security import TransportSecuritySettings

    mcp = MCPServer(
        "glpi-asset-mcp",
        description="Read GLPI assets from synced cache and generate inventory reports.",
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )
except Exception:
    mcp = MCPServer(
        "glpi-asset-mcp",
        description="Read GLPI assets from synced cache and generate inventory reports.",
    )


@mcp.tool(description="Return exact counts and distributions of GLPI computers (by OS family, inventory_source: local_agent/remote_inventory/manual/orphaned_inventory, and 30d health), network devices, agents, and software from synced asset cache.")
def asset_summary(sample_limit: Annotated[int, Field(ge=1, le=300)] = 100) -> dict:
    return service.asset_summary({"sample_limit": sample_limit})


@mcp.tool(description="List GLPI computers with inventory health status (active/stale/manual/unknown), inventory_source (local_agent/remote_inventory/manual/orphaned_inventory), hostname, IP, OS, agent version, and last inventory time. Filter by status, inventory_source, or agent_version.")
def glpi_agent_list(
    query: str | None = None,
    agent_version: str | None = None,
    inventory_source: Literal["local_agent", "remote_inventory", "manual", "orphaned_inventory"] | None = None,
    status: Literal["active", "stale", "manual", "unknown"] | None = None,
    stale_days: Annotated[int, Field(ge=1, le=3650)] = 30,
    max_items: Annotated[int, Field(ge=1, le=300)] = 300,
    limit: Annotated[int, Field(ge=1, le=300)] = 50,
    date_fields: list[str] | None = None,
    version_fields: list[str] | None = None,
) -> dict:
    return service.glpi_agent_list({
        "query": query,
        "agent_version": agent_version,
        "inventory_source": inventory_source,
        "status": status,
        "stale_days": stale_days,
        "max_items": max_items,
        "limit": limit,
        "date_fields": date_fields,
        "version_fields": version_fields,
    })


@mcp.tool(description="Query Windows/Linux/ESXi computers by text, IP, software, OS family, or inventory_source (local_agent/remote_inventory/manual/orphaned_inventory). Returns compact bounded chat data; use a report tool for complete exports.")
def asset_inventory_query(
    query: str | None = None,
    os_family: Literal["windows", "linux", "esxi", "unknown"] | None = None,
    inventory_source: Literal["local_agent", "remote_inventory", "manual", "orphaned_inventory"] | None = None,
    ip: str | None = None,
    software: str | None = None,
    max_items: Annotated[int, Field(ge=1, le=300)] = 300,
    limit: Annotated[int, Field(ge=1, le=200)] = 50,
) -> dict:
    return service.asset_inventory_query({
        "query": query,
        "os_family": os_family,
        "inventory_source": inventory_source,
        "ip": ip,
        "software": software,
        "max_items": max_items,
        "limit": limit,
    })


@mcp.tool(description="Get one live complete normalized asset view directly from GLPI including software, IP/MAC, and storage. Use for one specific asset only.")
def asset_full_details(
    id: Annotated[int, Field(ge=1)],
    asset_type: Literal["computer", "network_device"] = "computer",
    include_raw: bool = False,
) -> dict:
    return service.asset_full_details({
        "id": id,
        "asset_type": asset_type,
        "include_raw": include_raw,
    })


@mcp.tool(description="Search installed software inline across all synced computers in one fast call. If no_matches=true, report no match and do not retry with package-name variants.")
def software_inventory_query(
    query: str | None = None,
    computer_query: str | None = None,
    os_family: Literal["windows", "linux", "esxi", "unknown"] | None = None,
    max_computers: Annotated[int, Field(ge=1, le=300)] = 300,
    limit: Annotated[int, Field(ge=1, le=300)] = 50,
) -> dict:
    return service.software_inventory_query({
        "query": query,
        "computer_query": computer_query,
        "os_family": os_family,
        "max_computers": max_computers,
        "limit": limit,
    })


@mcp.tool(description="Generate one CSV/XLSX software report across synced computers. Present the report path/download_path, row count, and preview rows.")
def software_inventory_report(
    max_computers: Annotated[int, Field(ge=1, le=300)] = 300,
    os_family: Literal["windows", "linux", "esxi", "unknown"] | None = None,
    query: str | None = None,
    format: Literal["csv", "xlsx"] = "xlsx",
) -> dict:
    return service.software_inventory_report({
        "max_computers": max_computers,
        "os_family": os_family,
        "query": query,
        "format": format,
    })


@mcp.tool(description="Generate a computer inventory report in one call for requested fields such as name, operating_system, os_version, ip_address, mac_address, inventory_source, update_source, location, manufacturer, model, software_count.")
def asset_inventory_report(
    query: str | None = None,
    os_family: Literal["windows", "linux", "esxi", "unknown"] | None = None,
    inventory_source: Literal["local_agent", "remote_inventory", "manual", "orphaned_inventory"] | None = None,
    format: Literal["csv", "xlsx"] = "xlsx",
    max_items: Annotated[int, Field(ge=1, le=300)] = 300,
    fields: list[Literal[
        "name", "serial_number", "hostname", "operating_system", "os_version",
        "ip_address", "mac_address", "location", "manufacturer", "model",
        "asset_tag", "owner", "owner_group", "owner_email",
        "inventory_source", "update_source", "software_count", "updated",
    ]] | None = None,
) -> dict:
    return service.asset_inventory_report({
        "query": query,
        "os_family": os_family,
        "inventory_source": inventory_source,
        "format": format,
        "max_items": max_items,
        "fields": fields,
    })


@mcp.tool(description="Generate a network device inventory report in one call for selected fields such as name, ip_address, mac_address, manufacturer, model, location, status, and network_ports.")
def network_device_report(
    query: str | None = None,
    format: Literal["csv", "xlsx"] = "xlsx",
    max_items: Annotated[int, Field(ge=1, le=300)] = 300,
    fields: list[Literal[
        "name", "serial_number", "hostname", "ip_address", "mac_address",
        "manufacturer", "model", "location", "status", "asset_tag",
        "owner", "owner_group", "network_ports", "updated",
    ]] | None = None,
) -> dict:
    return service.network_device_report({
        "query": query,
        "format": format,
        "max_items": max_items,
        "fields": fields,
    })


@mcp.tool(description="Check GLPI Asset MCP health: cache sync status, GLPI upstream reachability, and reports directory writability.")
def health_check() -> dict:
    return service.health_check()


async def _send_json(send, status: int, body: dict[str, Any]) -> None:
    raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
    await send({
        "type": "http.response.start",
        "status": status,
        "headers": [
            (b"content-type", b"application/json; charset=utf-8"),
            (b"content-length", str(len(raw)).encode("ascii")),
        ],
    })
    await send({"type": "http.response.body", "body": raw})


async def _send_file(send, path: Path) -> None:
    data = path.read_bytes()
    ctype, _ = mimetypes.guess_type(str(path))
    ctype = ctype or "application/octet-stream"
    await send({
        "type": "http.response.start",
        "status": 200,
        "headers": [
            (b"content-type", ctype.encode("ascii")),
            (b"content-disposition", f'attachment; filename="{path.name}"'.encode("ascii")),
            (b"content-length", str(len(data)).encode("ascii")),
        ],
    })
    await send({"type": "http.response.body", "body": data})


def build_asgi_app(streamable_path: str = "/mcp"):
    """Wrap MCP streamable-http ASGI app with /health, /_selftest/meta-contract, /reports/, and header propagation."""
    # Configure stateless JSON streamable-http app across mcp 2.x API variants
    if hasattr(mcp, "streamable_http_app"):
        try:
            inner_app = mcp.streamable_http_app(
                streamable_http_path=streamable_path,
                stateless_http=True,
                json_response=True,
            )
        except TypeError:
            if hasattr(mcp, "settings"):
                mcp.settings.streamable_http_path = streamable_path
                mcp.settings.stateless_http = True
                mcp.settings.json_response = True
            inner_app = mcp.streamable_http_app()
    else:
        raise RuntimeError("Installed mcp package does not expose streamable_http_app()")

    async def app(scope, receive, send):
        if scope["type"] != "http":
            await inner_app(scope, receive, send)
            return

        path = scope.get("path", "")
        method = scope.get("method", "GET").upper()
        headers_map = {k.decode("latin1").lower(): v.decode("latin1") for k, v in scope.get("headers", [])}

        # Default interactive=True unless explicitly X-MCP-Interactive: 0
        raw_inter = headers_map.get("x-mcp-interactive")
        interactive = True if raw_inter is None else raw_inter.strip() not in ("0", "false", "no")

        if method == "GET" and path == "/health":
            await _send_json(send, 200, {"status": "ok", "service": "glpi-asset-mcp", "version": "0.2.0"})
            return

        if method == "GET" and path == "/_selftest/meta-contract":
            if not service.settings.enable_selftest:
                await _send_json(send, 404, {"error": "selftest disabled"})
                return
            payload = service.run_meta_contract_selftest()
            await _send_json(send, 200, payload)
            return

        if method == "GET" and path.startswith("/reports/"):
            fname = path[len("/reports/"):]
            if "/" in fname or "\\" in fname or ".." in fname or not fname:
                await _send_json(send, 400, {"error": "invalid report filename"})
                return
            candidate = (service.settings.reports_dir / fname).resolve()
            if candidate.parent != service.settings.reports_dir or not candidate.is_file():
                await _send_json(send, 404, {"error": "report not found"})
                return
            if candidate.suffix.lower() not in (".csv", ".xlsx"):
                await _send_json(send, 403, {"error": "unsupported report file type"})
                return
            await _send_file(send, candidate)
            return

        token = _INTERACTIVE_CTX.set(interactive)
        try:
            await inner_app(scope, receive, send)
        finally:
            _INTERACTIVE_CTX.reset(token)

    return app


def main() -> None:
    host = os.environ.get("GLPI_MCP_HTTP_HOST", "0.0.0.0")
    port = int(os.environ.get("GLPI_MCP_HTTP_PORT", "8000"))
    path = os.environ.get("GLPI_MCP_HTTP_PATH", "/mcp")
    cleanup_expired_reports(service.settings.reports_dir)
    asgi_app = build_asgi_app(streamable_path=path)
    try:
        uvicorn.run(asgi_app, host=host, port=port, log_level="info")
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
