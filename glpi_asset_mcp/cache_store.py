from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .glpi_client import INVENTORY_SOURCES
from .meta import utc_iso
from .reports import generate_report

VALID_AGENT_STATUSES = ("active", "stale", "manual", "unknown")


def _inv_source_sql(alias: str = "") -> str:
    """SQL expression for inventory_source with safe fallback before first re-sync."""
    p = f"{alias}." if alias else ""
    return (
        f"COALESCE("
        f"NULLIF({p}extra->>'inventory_source', ''), "
        f"CASE "
        f"WHEN {p}last_inventory_at IS NULL AND COALESCE({p}agent_version, '') = '' THEN 'manual' "
        f"WHEN COALESCE({p}agent_version, '') <> '' THEN 'local_agent' "
        f"ELSE 'remote_inventory' "
        f"END"
        f")"
    )


def _format_agent_version(raw_ver: str | None, inv_source: str) -> str:
    ver = (raw_ver or "").strip()
    if ver:
        return ver
    if inv_source == "remote_inventory":
        return "remote_inventory (no local agent)"
    if inv_source == "manual":
        return "none (manual)"
    if inv_source == "orphaned_inventory":
        return "missing (orphaned)"
    return "unknown"


class CacheUnavailableError(RuntimeError):
    """Raised when the read-only PostgreSQL asset cache cannot be reached."""


def _connect(dsn: str):
    try:
        import psycopg
    except ImportError as exc:
        raise CacheUnavailableError("psycopg is required for asset_cache access") from exc
    try:
        return psycopg.connect(dsn, connect_timeout=5)
    except Exception as exc:
        raise CacheUnavailableError(f"Cannot connect to asset_cache: {exc}") from exc


class AssetCacheStore:
    """Read-only PostgreSQL query layer for glpi-asset-mcp (uses ASSET_CACHE_DSN_RO only).

    Contract invariants:
      - NEVER queries sync_state (REVOKE ALL for glpi_mcp).
      - Reads freshness exclusively from sync_epoch.
      - Only write exception is report_job (INSERT/UPDATE report metadata).
    """

    def __init__(self, dsn_ro: str) -> None:
        self.dsn_ro = dsn_ro

    def get_sync_epoch(self) -> dict[str, Any] | None:
        try:
            with _connect(self.dsn_ro) as conn, conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT last_started_at, last_completed_at, source_watermark,
                           entities_ok, entities_total, is_full_refresh, duration_ms
                    FROM sync_epoch
                    WHERE id = true
                    LIMIT 1
                    """
                )
                row = cur.fetchone()
                if not row:
                    return None
                return {
                    "last_started_at": row[0],
                    "last_completed_at": row[1],
                    "source_watermark": row[2],
                    "entities_ok": int(row[3]),
                    "entities_total": int(row[4]),
                    "is_full_refresh": bool(row[5]),
                    "duration_ms": int(row[6]) if row[6] is not None else None,
                }
        except CacheUnavailableError:
            raise
        except Exception as exc:
            raise CacheUnavailableError(f"sync_epoch query failed: {exc}") from exc

    def record_report_job(
        self,
        *,
        report_type: str,
        params: dict[str, Any],
        status: str,
        file_path: str | None = None,
        file_bytes: int | None = None,
        row_count: int | None = None,
        error: str | None = None,
        requested_by: str = "glpi-asset-mcp",
    ) -> int | None:
        ttl = max(60, int(os.environ.get("GLPI_REPORT_RETENTION_SECONDS", "86400")))
        now = datetime.now(timezone.utc)
        expires_at = now + timedelta(seconds=ttl)
        try:
            with _connect(self.dsn_ro) as conn, conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO report_job (
                        report_type, params, status, file_path, file_bytes,
                        row_count, requested_by, started_at, finished_at, error, expires_at
                    )
                    VALUES (%s, %s::jsonb, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    (
                        report_type,
                        json.dumps(params, ensure_ascii=False, default=str),
                        status,
                        file_path,
                        file_bytes,
                        row_count,
                        requested_by,
                        now,
                        now,
                        error,
                        expires_at,
                    ),
                )
                row = cur.fetchone()
                conn.commit()
                return int(row[0]) if row else None
        except Exception:
            # Never fail a generated report solely because job metadata write failed
            return None

    def asset_summary(self) -> dict[str, Any]:
        with _connect(self.dsn_ro) as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM asset WHERE NOT is_deleted")
            comp_total = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT COALESCE(NULLIF(os_family, ''), 'unknown'), COUNT(*)
                FROM asset
                WHERE NOT is_deleted
                GROUP BY 1
                ORDER BY 2 DESC
                """
            )
            os_breakdown = {row[0]: int(row[1]) for row in cur.fetchall()}

            inv_src_expr = _inv_source_sql()

            cur.execute(
                f"""
                SELECT
                    CASE
                        WHEN NULLIF(agent_version, '') IS NOT NULL THEN agent_version
                        WHEN {inv_src_expr} = 'remote_inventory' THEN 'remote_inventory (no local agent)'
                        WHEN {inv_src_expr} = 'manual' THEN 'manual (no agent)'
                        WHEN {inv_src_expr} = 'orphaned_inventory' THEN 'orphaned_inventory (missing agent)'
                        ELSE 'unknown'
                    END AS ver_bucket,
                    COUNT(*)
                FROM asset
                WHERE NOT is_deleted
                GROUP BY 1
                ORDER BY 2 DESC
                LIMIT 12
                """
            )
            agent_versions = {row[0]: int(row[1]) for row in cur.fetchall()}

            cur.execute(
                f"""
                SELECT
                    {inv_src_expr} AS inv_source,
                    COUNT(*) AS total_cnt,
                    COUNT(*) FILTER (WHERE last_inventory_at IS NOT NULL AND last_inventory_at >= now() - interval '30 days') AS active_30d,
                    COUNT(*) FILTER (WHERE last_inventory_at IS NOT NULL AND last_inventory_at < now() - interval '30 days') AS stale_30d,
                    COUNT(*) FILTER (WHERE last_inventory_at IS NULL) AS no_inventory
                FROM asset
                WHERE NOT is_deleted
                GROUP BY 1
                ORDER BY 2 DESC
                """
            )
            src_rows = cur.fetchall()
            computers_by_inventory_source: dict[str, int] = {}
            by_source_health: dict[str, dict[str, int]] = {}
            active_total = 0
            stale_total = 0
            manual_no_inv = 0
            unknown_inv = 0
            for src_name, tot, act, stl, no_inv in src_rows:
                tot_i, act_i, stl_i, no_inv_i = int(tot), int(act), int(stl), int(no_inv)
                computers_by_inventory_source[src_name] = tot_i
                by_source_health[src_name] = {
                    "total": tot_i,
                    "active_30d": act_i,
                    "stale_30d": stl_i,
                    "no_inventory": no_inv_i,
                }
                active_total += act_i
                stale_total += stl_i
                if src_name == "manual":
                    manual_no_inv += no_inv_i
                else:
                    unknown_inv += no_inv_i

            agent_health = {
                "active_30d": active_total,
                "stale_30d": stale_total,
                "manual_no_inventory": manual_no_inv,
                "unknown_inventory": unknown_inv,
                "by_inventory_source": by_source_health,
            }

            cur.execute("SELECT COUNT(*) FROM net_device")
            net_total = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT COALESCE(NULLIF(manufacturer, ''), 'unknown'), COUNT(*)
                FROM net_device
                GROUP BY 1
                ORDER BY 2 DESC
                LIMIT 12
                """
            )
            net_manufacturers = {row[0]: int(row[1]) for row in cur.fetchall()}

            cur.execute("SELECT COUNT(*), COUNT(DISTINCT name) FROM software")
            sw_row = cur.fetchone()
            sw_installations = int(sw_row[0])
            sw_titles = int(sw_row[1])

            cur.execute("SELECT COUNT(*) FROM net_iface")
            iface_total = int(cur.fetchone()[0])

            cur.execute("SELECT COUNT(*) FROM disk")
            disk_total = int(cur.fetchone()[0])

        return {
            "computers_total": comp_total,
            "network_devices_total": net_total,
            "software_installations_total": sw_installations,
            "software_distinct_titles": sw_titles,
            "network_interfaces_total": iface_total,
            "disks_total": disk_total,
            "computers_by_os_family": os_breakdown,
            "computers_by_inventory_source": computers_by_inventory_source,
            "agent_health_30d": agent_health,
            "top_agent_versions": agent_versions,
            "network_devices_by_manufacturer": net_manufacturers,
        }

    def glpi_agent_list(
        self,
        *,
        query: str | None = None,
        agent_version: str | None = None,
        inventory_source: str | None = None,
        status: str | None = None,
        stale_days: int = 30,
        limit: int = 50,
    ) -> dict[str, Any]:
        limit = max(1, min(limit, 300))
        inv_src_expr = _inv_source_sql("a")
        clauses = ["NOT a.is_deleted"]
        params: list[Any] = []

        if inventory_source and inventory_source.strip():
            src_val = inventory_source.strip().lower()
            if src_val not in INVENTORY_SOURCES:
                raise ValueError(f"Unsupported inventory_source: {inventory_source!r}. Must be one of {', '.join(INVENTORY_SOURCES)}")
            clauses.append(f"{inv_src_expr} = %s")
            params.append(src_val)

        if status and status.strip():
            st_val = status.strip().lower()
            if st_val not in VALID_AGENT_STATUSES:
                raise ValueError(f"Unsupported status: {status!r}. Must be one of {', '.join(VALID_AGENT_STATUSES)}")
            if st_val == "active":
                clauses.append("a.last_inventory_at IS NOT NULL AND a.last_inventory_at >= now() - (%s || ' days')::interval")
                params.append(stale_days)
            elif st_val == "stale":
                clauses.append("a.last_inventory_at IS NOT NULL AND a.last_inventory_at < now() - (%s || ' days')::interval")
                params.append(stale_days)
            elif st_val == "manual":
                clauses.append(f"a.last_inventory_at IS NULL AND {inv_src_expr} = 'manual'")
            elif st_val == "unknown":
                clauses.append(f"a.last_inventory_at IS NULL AND {inv_src_expr} <> 'manual'")

        if agent_version and agent_version.strip():
            clauses.append("COALESCE(a.agent_version, '') ILIKE %s")
            params.append(f"%{agent_version.strip()}%")

        if query and query.strip():
            q = f"%{query.strip()}%"
            clauses.append(
                "("
                "a.name ILIKE %s OR COALESCE(a.os_version, '') ILIKE %s "
                "OR COALESCE(a.os_family, '') ILIKE %s OR COALESCE(a.location, '') ILIKE %s "
                "OR COALESCE(a.agent_version, '') ILIKE %s "
                "OR COALESCE(a.extra->>'operating_system', '') ILIKE %s "
                "OR COALESCE(a.extra->>'update_source', '') ILIKE %s "
                "OR EXISTS (SELECT 1 FROM net_iface ni WHERE ni.asset_glpi_id = a.glpi_id AND host(ni.ip) ILIKE %s)"
                ")"
            )
            params.extend([q, q, q, q, q, q, q, q])

        where_sql = " AND ".join(clauses)

        with _connect(self.dsn_ro) as conn, conn.cursor() as cur:
            # Compute EXACT aggregate counts BEFORE LIMIT (fixes v0.1 post-truncation count bug)
            cur.execute(
                f"""
                SELECT
                    COUNT(*) AS total_matches,
                    COUNT(*) FILTER (WHERE a.last_inventory_at IS NOT NULL
                                     AND a.last_inventory_at >= now() - (%s || ' days')::interval) AS active_cnt,
                    COUNT(*) FILTER (WHERE a.last_inventory_at IS NOT NULL
                                     AND a.last_inventory_at < now() - (%s || ' days')::interval) AS stale_cnt,
                    COUNT(*) FILTER (WHERE a.last_inventory_at IS NULL
                                     AND {inv_src_expr} = 'manual') AS manual_cnt,
                    COUNT(*) FILTER (WHERE a.last_inventory_at IS NULL
                                     AND {inv_src_expr} <> 'manual') AS unknown_cnt
                FROM asset a
                WHERE {where_sql}
                """,
                [stale_days, stale_days, *params],
            )
            c_row = cur.fetchone()
            total_matches = int(c_row[0])
            active_cnt = int(c_row[1])
            stale_cnt = int(c_row[2])
            manual_cnt = int(c_row[3])
            unknown_cnt = int(c_row[4])

            cur.execute(
                f"""
                SELECT {inv_src_expr} AS inv_source, COUNT(*)
                FROM asset a
                WHERE {where_sql}
                GROUP BY 1
                ORDER BY 2 DESC
                """,
                params,
            )
            by_inventory_source = {row[0]: int(row[1]) for row in cur.fetchall()}

            cur.execute(
                f"""
                SELECT
                    a.glpi_id,
                    a.name,
                    a.os_family,
                    a.os_version,
                    COALESCE(a.agent_version, '') AS agent_version,
                    a.last_inventory_at,
                    a.location,
                    COALESCE(a.extra->>'operating_system', '') AS operating_system,
                    COALESCE(
                        ARRAY(
                            SELECT DISTINCT host(ni.ip)
                            FROM net_iface ni
                            WHERE ni.asset_glpi_id = a.glpi_id AND ni.ip IS NOT NULL
                            ORDER BY 1
                            LIMIT 5
                        ),
                        ARRAY[]::text[]
                    ) AS ips,
                    COALESCE(a.extra->>'owner', '') AS owner,
                    COALESCE(a.extra->>'owner_group', '') AS owner_group,
                    COALESCE(a.extra->>'owner_email', '') AS owner_email,
                    {inv_src_expr} AS inventory_source,
                    COALESCE(a.extra->>'update_source', '') AS update_source
                FROM asset a
                WHERE {where_sql}
                ORDER BY a.last_inventory_at ASC NULLS LAST, a.glpi_id ASC
                LIMIT %s
                """,
                [*params, limit],
            )
            rows = cur.fetchall()

        now = datetime.now(timezone.utc)
        agents: list[dict[str, Any]] = []
        for r in rows:
            last_inv: datetime | None = r[5]
            inv_src = str(r[12] or "manual")
            age_days: int | None = None
            if last_inv is not None:
                if last_inv.tzinfo is None:
                    last_inv = last_inv.replace(tzinfo=timezone.utc)
                age_days = max(0, (now - last_inv.astimezone(timezone.utc)).days)
                row_status = "stale" if age_days >= stale_days else "active"
            else:
                row_status = "manual" if inv_src == "manual" else "unknown"
            agents.append({
                "id": int(r[0]),
                "hostname": r[1],
                "status": row_status,
                "inventory_source": inv_src,
                "update_source": r[13] or "",
                "ip_addresses": list(r[8] or []),
                "owner": r[9] or "",
                "owner_group": r[10] or "",
                "owner_email": r[11] or "",
                "os": r[7] or r[3] or "",
                "os_family": r[2] or "unknown",
                "agent_version": _format_agent_version(r[4], inv_src),
                "last_inventory": utc_iso(last_inv) or ("none (manual)" if inv_src == "manual" else "unknown"),
                "age_days": age_days,
                "location": r[6] or "",
            })

        return {
            "summary": {
                "total_matches": total_matches,
                "returned": len(agents),
                "active": active_cnt,
                "stale": stale_cnt,
                "manual": manual_cnt,
                "unknown": unknown_cnt,
                "stale_threshold_days": stale_days,
                "by_inventory_source": by_inventory_source,
            },
            "total_matches": total_matches,
            "returned": len(agents),
            "truncated": total_matches > len(agents),
            "agents": agents,
        }

    def asset_inventory_query(
        self,
        *,
        query: str | None = None,
        os_family: str | None = None,
        inventory_source: str | None = None,
        ip: str | None = None,
        software: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        limit = max(1, min(limit, 300))
        inv_src_expr = _inv_source_sql("a")
        clauses = ["NOT a.is_deleted"]
        params: list[Any] = []

        if os_family and os_family.strip():
            clauses.append("a.os_family = %s")
            params.append(os_family.strip().lower())

        if inventory_source and inventory_source.strip():
            src_val = inventory_source.strip().lower()
            if src_val not in INVENTORY_SOURCES:
                raise ValueError(f"Unsupported inventory_source: {inventory_source!r}. Must be one of {', '.join(INVENTORY_SOURCES)}")
            clauses.append(f"{inv_src_expr} = %s")
            params.append(src_val)

        if query and query.strip():
            q = f"%{query.strip()}%"
            clauses.append(
                "("
                "a.name ILIKE %s OR COALESCE(a.serial, '') ILIKE %s "
                "OR COALESCE(a.location, '') ILIKE %s OR COALESCE(a.manufacturer, '') ILIKE %s "
                "OR COALESCE(a.model, '') ILIKE %s OR COALESCE(a.os_version, '') ILIKE %s "
                "OR COALESCE(a.extra->>'operating_system', '') ILIKE %s "
                "OR COALESCE(a.extra->>'owner', '') ILIKE %s "
                "OR COALESCE(a.extra->>'owner_group', '') ILIKE %s"
                ")"
            )
            params.extend([q, q, q, q, q, q, q, q, q])

        if ip and ip.strip():
            clauses.append(
                "EXISTS (SELECT 1 FROM net_iface ni WHERE ni.asset_glpi_id = a.glpi_id AND host(ni.ip) ILIKE %s)"
            )
            params.append(f"%{ip.strip()}%")

        if software and software.strip():
            clauses.append(
                "EXISTS (SELECT 1 FROM software s WHERE s.asset_glpi_id = a.glpi_id AND s.name ILIKE %s)"
            )
            params.append(f"%{software.strip()}%")

        where_sql = " AND ".join(clauses)

        with _connect(self.dsn_ro) as conn, conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM asset a WHERE {where_sql}", params)
            total_matches = int(cur.fetchone()[0])

            cur.execute(
                f"""
                SELECT
                    a.glpi_id, a.name, a.os_family,
                    COALESCE(a.extra->>'operating_system', '') AS operating_system,
                    a.os_version, a.location, a.status, a.manufacturer, a.model,
                    a.agent_version, a.cpu_cores, a.memory_mb, a.last_inventory_at, a.glpi_date_mod,
                    COALESCE(
                        ARRAY(
                            SELECT DISTINCT host(ni.ip)
                            FROM net_iface ni
                            WHERE ni.asset_glpi_id = a.glpi_id AND ni.ip IS NOT NULL
                            ORDER BY 1 LIMIT 5
                        ),
                        ARRAY[]::text[]
                    ) AS ips,
                    (SELECT COUNT(*) FROM software s WHERE s.asset_glpi_id = a.glpi_id) AS sw_count,
                    COALESCE(a.extra->>'owner', '') AS owner,
                    COALESCE(a.extra->>'owner_group', '') AS owner_group,
                    COALESCE(a.extra->>'owner_email', '') AS owner_email,
                    {inv_src_expr} AS inventory_source,
                    COALESCE(a.extra->>'update_source', '') AS update_source
                FROM asset a
                WHERE {where_sql}
                ORDER BY a.glpi_id ASC
                LIMIT %s
                """,
                [*params, limit],
            )
            rows = cur.fetchall()

        items = [
            {
                "id": int(r[0]),
                "name": r[1],
                "os_family": r[2] or "unknown",
                "operating_system": r[3] or "",
                "os_version": r[4] or "",
                "location": r[5] or "",
                "status": r[6] or "",
                "manufacturer": r[7] or "",
                "model": r[8] or "",
                "agent_version": r[9] or "",
                "inventory_source": str(r[19] or "manual"),
                "update_source": r[20] or "",
                "cpu_cores": r[10],
                "memory_mb": r[11],
                "last_inventory_at": utc_iso(r[12]),
                "updated": utc_iso(r[13]),
                "ip_addresses": list(r[14] or []),
                "software_count": int(r[15]),
                "owner": r[16] or "",
                "owner_group": r[17] or "",
                "owner_email": r[18] or "",
            }
            for r in rows
        ]
        return {
            "total_matches": total_matches,
            "returned": len(items),
            "truncated": total_matches > len(items),
            "items": items,
        }

    def software_inventory_query(
        self,
        *,
        query: str | None = None,
        computer_query: str | None = None,
        os_family: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        limit = max(1, min(limit, 300))
        clauses = ["NOT a.is_deleted"]
        params: list[Any] = []

        if os_family and os_family.strip():
            clauses.append("a.os_family = %s")
            params.append(os_family.strip().lower())

        if computer_query and computer_query.strip():
            cq = f"%{computer_query.strip()}%"
            clauses.append("(a.name ILIKE %s OR COALESCE(a.location, '') ILIKE %s)")
            params.extend([cq, cq])

        if query and query.strip():
            sq = f"%{query.strip()}%"
            clauses.append("(s.name ILIKE %s OR COALESCE(s.version, '') ILIKE %s OR COALESCE(s.vendor, '') ILIKE %s)")
            params.extend([sq, sq, sq])

        where_sql = " AND ".join(clauses)
        name_rank_sql = "0"
        rank_params: list[Any] = []
        if query and query.strip():
            name_rank_sql = "CASE WHEN s.name ILIKE %s THEN 0 ELSE 1 END"
            rank_params.append(f"%{query.strip()}%")

        with _connect(self.dsn_ro) as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM asset WHERE NOT is_deleted")
            searched_computers = int(cur.fetchone()[0])

            cur.execute(
                f"""
                SELECT COUNT(*), COUNT(DISTINCT a.glpi_id)
                FROM software s
                JOIN asset a ON a.glpi_id = s.asset_glpi_id
                WHERE {where_sql}
                """,
                params,
            )
            c_row = cur.fetchone()
            total_matches = int(c_row[0])
            matched_computer_count = int(c_row[1])

            # Host-level aggregation across ALL matching rows (never derived from truncated items!)
            cur.execute(
                f"""
                SELECT
                    a.glpi_id,
                    a.name,
                    COALESCE(a.os_family, 'unknown') AS os_family,
                    COUNT(*) AS pkg_count,
                    ARRAY(
                        SELECT DISTINCT (s2.name || COALESCE(' ' || NULLIF(s2.version, ''), ''))
                        FROM software s2
                        WHERE s2.asset_glpi_id = a.glpi_id
                          AND (
                              %s = ''
                              OR s2.name ILIKE %s
                              OR COALESCE(s2.version, '') ILIKE %s
                              OR COALESCE(s2.vendor, '') ILIKE %s
                          )
                        ORDER BY 1
                        LIMIT 5
                    ) AS sample_packages,
                    COALESCE(
                        ARRAY(
                            SELECT DISTINCT host(ni.ip)
                            FROM net_iface ni
                            WHERE ni.asset_glpi_id = a.glpi_id AND ni.ip IS NOT NULL
                            ORDER BY 1
                            LIMIT 5
                        ),
                        ARRAY[]::text[]
                    ) AS ips,
                    COALESCE(a.extra->>'owner', '') AS owner,
                    COALESCE(a.extra->>'owner_group', '') AS owner_group,
                    COALESCE(a.extra->>'owner_email', '') AS owner_email,
                    COALESCE(a.location, '') AS location
                FROM software s
                JOIN asset a ON a.glpi_id = s.asset_glpi_id
                WHERE {where_sql}
                GROUP BY a.glpi_id, a.name, a.os_family, a.location, a.extra
                ORDER BY a.name ASC
                LIMIT %s
                """,
                [
                    (query or "").strip(),
                    f"%{(query or '').strip()}%",
                    f"%{(query or '').strip()}%",
                    f"%{(query or '').strip()}%",
                    *params,
                    min(max(limit, 50), 200),
                ],
            )
            host_rows = cur.fetchall()

            # Package-level rows: rank direct software-name matches BEFORE version/vendor-only matches
            cur.execute(
                f"""
                SELECT
                    a.glpi_id, a.name, a.os_family,
                    s.name, COALESCE(s.version, ''), COALESCE(s.vendor, ''), s.glpi_date_mod,
                    COALESCE(
                        (SELECT string_agg(DISTINCT host(ni.ip), ', ' ORDER BY host(ni.ip))
                         FROM net_iface ni WHERE ni.asset_glpi_id = a.glpi_id AND ni.ip IS NOT NULL), ''
                    ) AS ip_str,
                    COALESCE(a.extra->>'owner', '') AS owner
                FROM software s
                JOIN asset a ON a.glpi_id = s.asset_glpi_id
                WHERE {where_sql}
                ORDER BY {name_rank_sql} ASC, s.name ASC, a.name ASC
                LIMIT %s
                """,
                [*params, *rank_params, limit],
            )
            rows = cur.fetchall()

        matched_computers = [
            {
                "computer_id": int(hr[0]),
                "hostname": hr[1],
                "ip_addresses": list(hr[5] or []),
                "owner": hr[6] or "",
                "owner_group": hr[7] or "",
                "owner_email": hr[8] or "",
                "location": hr[9] or "",
                "os_family": hr[2],
                "matched_package_count": int(hr[3]),
                "sample_packages": list(hr[4] or []),
            }
            for hr in host_rows
        ]
        items = [
            {
                "computer_id": int(r[0]),
                "computer": r[1],
                "ip_address": r[7] or "",
                "owner": r[8] or "",
                "os_family": r[2] or "unknown",
                "name": r[3],
                "version": r[4],
                "vendor": r[5],
                "updated": utc_iso(r[6]) or "",
            }
            for r in rows
        ]
        return {
            "query": query,
            "computer_query": computer_query,
            "searched_computers": searched_computers,
            "matched_computer_count": matched_computer_count,
            "matched_computers_returned": len(matched_computers),
            "matched_computers": matched_computers,
            "total_matches": total_matches,
            "returned": len(items),
            "truncated": total_matches > len(items) or matched_computer_count > len(matched_computers),
            "items": items,
            "no_matches": total_matches == 0,
            "message": (
                "No matching software was found in the synced GLPI asset cache. "
                "Do not retry with package-name variants."
                if total_matches == 0
                else (
                    f"Matched {matched_computer_count} distinct computers ({total_matches} total software rows). "
                    "Use matched_computer_count and matched_computers for accurate host counts; "
                    "items is capped at limit for package detail preview."
                )
            ),
        }

    def software_inventory_report(
        self,
        *,
        reports_dir: Path,
        os_family: str | None = None,
        query: str | None = None,
        file_format: str = "xlsx",
        max_rows: int = 50000,
    ) -> dict[str, Any]:
        clauses = ["NOT a.is_deleted"]
        params: list[Any] = []
        if os_family and os_family.strip():
            clauses.append("a.os_family = %s")
            params.append(os_family.strip().lower())
        if query and query.strip():
            sq = f"%{query.strip()}%"
            clauses.append("(s.name ILIKE %s OR COALESCE(s.version, '') ILIKE %s OR COALESCE(s.vendor, '') ILIKE %s)")
            params.extend([sq, sq, sq])
        where_sql = " AND ".join(clauses)

        with _connect(self.dsn_ro) as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT COUNT(*), COUNT(DISTINCT a.glpi_id)
                FROM software s
                JOIN asset a ON a.glpi_id = s.asset_glpi_id
                WHERE {where_sql}
                """,
                params,
            )
            total_matches, comp_count = cur.fetchone()
            total_matches = int(total_matches)
            comp_count = int(comp_count)

            cur.execute(
                f"""
                SELECT
                    s.name,
                    COALESCE(s.version, ''),
                    COALESCE(s.vendor, ''),
                    a.name,
                    COALESCE(
                        (SELECT string_agg(DISTINCT host(ni.ip), ', ' ORDER BY host(ni.ip))
                         FROM net_iface ni WHERE ni.asset_glpi_id = a.glpi_id AND ni.ip IS NOT NULL), ''
                    ) AS ips,
                    COALESCE(a.extra->>'owner', '') AS owner,
                    COALESCE(a.extra->>'owner_group', '') AS owner_group,
                    COALESCE(a.extra->>'owner_email', '') AS owner_email,
                    COALESCE(a.location, '') AS location,
                    s.glpi_date_mod
                FROM software s
                JOIN asset a ON a.glpi_id = s.asset_glpi_id
                WHERE {where_sql}
                ORDER BY s.name ASC, a.name ASC
                LIMIT %s
                """,
                [*params, max_rows],
            )
            db_rows = cur.fetchall()

        columns = [
            "Display name", "Version", "Vendor", "Installed on",
            "IP address", "Owner", "Owner group", "Owner email", "Location", "Updated",
        ]
        export_rows = [
            {
                "Display name": r[0],
                "Version": r[1],
                "Vendor": r[2],
                "Installed on": r[3],
                "IP address": r[4],
                "Owner": r[5],
                "Owner group": r[6],
                "Owner email": r[7],
                "Location": r[8],
                "Updated": utc_iso(r[9]) or "",
            }
            for r in db_rows
        ]
        report = generate_report(
            export_rows,
            reports_dir,
            report_type="software-inventory",
            file_format=file_format,
            columns=columns,
        )
        file_path = Path(report["path"])
        file_bytes = file_path.stat().st_size if file_path.exists() else None
        job_id = self.record_report_job(
            report_type="software_inventory_report",
            params={"os_family": os_family, "query": query, "format": file_format},
            status="done",
            file_path=str(file_path),
            file_bytes=file_bytes,
            row_count=len(export_rows),
        )
        if job_id is not None:
            report["job_id"] = job_id
        report["download_path"] = f"/glpi/reports/{file_path.name}"
        return {
            "computer_count": comp_count,
            "total_matches": total_matches,
            "software_row_count": len(export_rows),
            "returned": min(20, len(export_rows)),
            "truncated": total_matches > len(export_rows),
            "fields": columns,
            "preview": export_rows[:20],
            "report": report,
        }

    def asset_inventory_report(
        self,
        *,
        reports_dir: Path,
        query: str | None = None,
        os_family: str | None = None,
        inventory_source: str | None = None,
        file_format: str = "xlsx",
        fields: list[str] | None = None,
    ) -> dict[str, Any]:
        field_columns = {
            "name": "Name",
            "serial_number": "Serial number",
            "hostname": "Hostname",
            "operating_system": "Operating system",
            "os_version": "OS version",
            "ip_address": "IP address",
            "mac_address": "MAC address",
            "location": "Location",
            "manufacturer": "Manufacturer",
            "model": "Model",
            "asset_tag": "Asset tag",
            "owner": "Owner",
            "owner_group": "Owner group",
            "owner_email": "Owner email",
            "inventory_source": "Inventory source",
            "update_source": "Update source",
            "software_count": "Software count",
            "updated": "Updated",
        }
        requested = fields or [
            "name", "hostname", "ip_address", "operating_system", "os_version",
            "inventory_source", "owner", "owner_group", "location",
        ]
        unknown = [f for f in requested if f not in field_columns]
        if unknown:
            raise ValueError(f"Unsupported report fields: {', '.join(unknown)}")

        inv_src_expr = _inv_source_sql("a")
        clauses = ["NOT a.is_deleted"]
        params: list[Any] = []
        if os_family and os_family.strip():
            clauses.append("a.os_family = %s")
            params.append(os_family.strip().lower())
        if inventory_source and inventory_source.strip():
            src_val = inventory_source.strip().lower()
            if src_val not in INVENTORY_SOURCES:
                raise ValueError(f"Unsupported inventory_source: {inventory_source!r}. Must be one of {', '.join(INVENTORY_SOURCES)}")
            clauses.append(f"{inv_src_expr} = %s")
            params.append(src_val)
        if query and query.strip():
            q = f"%{query.strip()}%"
            clauses.append(
                "(a.name ILIKE %s OR COALESCE(a.location, '') ILIKE %s "
                "OR COALESCE(a.manufacturer, '') ILIKE %s OR COALESCE(a.model, '') ILIKE %s)"
            )
            params.extend([q, q, q, q])
        where_sql = " AND ".join(clauses)

        with _connect(self.dsn_ro) as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT
                    a.name,
                    COALESCE(a.serial, ''),
                    COALESCE(a.extra->>'operating_system', ''),
                    COALESCE(a.os_version, ''),
                    COALESCE(
                        (SELECT string_agg(DISTINCT host(ni.ip), ', ' ORDER BY host(ni.ip))
                         FROM net_iface ni WHERE ni.asset_glpi_id = a.glpi_id AND ni.ip IS NOT NULL), ''
                    ) AS ips,
                    COALESCE(
                        (SELECT string_agg(DISTINCT ni.mac::text, ', ' ORDER BY ni.mac::text)
                         FROM net_iface ni WHERE ni.asset_glpi_id = a.glpi_id AND ni.mac IS NOT NULL), ''
                    ) AS macs,
                    COALESCE(a.location, ''),
                    COALESCE(a.manufacturer, ''),
                    COALESCE(a.model, ''),
                    COALESCE(a.extra->>'asset_tag', ''),
                    (SELECT COUNT(*) FROM software s WHERE s.asset_glpi_id = a.glpi_id) AS sw_cnt,
                    a.glpi_date_mod,
                    COALESCE(a.extra->>'owner', ''),
                    COALESCE(a.extra->>'owner_group', ''),
                    COALESCE(a.extra->>'owner_email', ''),
                    {inv_src_expr} AS inventory_source,
                    COALESCE(a.extra->>'update_source', '') AS update_source
                FROM asset a
                WHERE {where_sql}
                ORDER BY a.glpi_id ASC
                """,
                params,
            )
            db_rows = cur.fetchall()

        columns = [field_columns[f] for f in requested]
        projected: list[dict[str, Any]] = []
        for r in db_rows:
            full = {
                "Name": r[0],
                "Serial number": r[1],
                "Hostname": r[0],
                "Operating system": r[2],
                "OS version": r[3],
                "IP address": r[4],
                "MAC address": r[5],
                "Location": r[6],
                "Manufacturer": r[7],
                "Model": r[8],
                "Asset tag": r[9],
                "Software count": int(r[10]),
                "Updated": utc_iso(r[11]) or "",
                "Owner": r[12],
                "Owner group": r[13],
                "Owner email": r[14],
                "Inventory source": str(r[15] or "manual"),
                "Update source": r[16] or "",
            }
            projected.append({col: full.get(col, "") for col in columns})

        report = generate_report(
            projected,
            reports_dir,
            report_type="asset-inventory",
            file_format=file_format,
            columns=columns,
        )
        file_path = Path(report["path"])
        file_bytes = file_path.stat().st_size if file_path.exists() else None
        job_id = self.record_report_job(
            report_type="asset_inventory_report",
            params={"query": query, "os_family": os_family, "inventory_source": inventory_source, "format": file_format, "fields": requested},
            status="done",
            file_path=str(file_path),
            file_bytes=file_bytes,
            row_count=len(projected),
        )
        if job_id is not None:
            report["job_id"] = job_id
        report["download_path"] = f"/glpi/reports/{file_path.name}"
        return {
            "total_matches": len(projected),
            "returned": min(20, len(projected)),
            "truncated": len(projected) > 20,
            "fields": requested,
            "preview": projected[:20],
            "report": report,
        }

    def network_device_report(
        self,
        *,
        reports_dir: Path,
        query: str | None = None,
        file_format: str = "xlsx",
        fields: list[str] | None = None,
    ) -> dict[str, Any]:
        field_columns = {
            "name": "Name",
            "serial_number": "Serial number",
            "hostname": "Hostname",
            "ip_address": "IP address",
            "mac_address": "MAC address",
            "manufacturer": "Manufacturer",
            "model": "Model",
            "location": "Location",
            "status": "Status",
            "asset_tag": "Asset tag",
            "owner": "Owner",
            "owner_group": "Owner group",
            "network_ports": "Network ports",
            "updated": "Updated",
        }
        requested = fields or [
            "name", "hostname", "ip_address", "mac_address",
            "manufacturer", "model", "location", "owner", "status", "network_ports",
        ]
        unknown = [f for f in requested if f not in field_columns]
        if unknown:
            raise ValueError(f"Unsupported network report fields: {', '.join(unknown)}")

        clauses = ["1=1"]
        params: list[Any] = []
        if query and query.strip():
            q = f"%{query.strip()}%"
            clauses.append(
                "("
                "name ILIKE %s OR COALESCE(manufacturer, '') ILIKE %s OR COALESCE(model, '') ILIKE %s "
                "OR COALESCE(location, '') ILIKE %s OR COALESCE(device_type, '') ILIKE %s "
                "OR COALESCE(host(ip), '') ILIKE %s"
                ")"
            )
            params.extend([q, q, q, q, q, q])
        where_sql = " AND ".join(clauses)

        with _connect(self.dsn_ro) as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT
                    name,
                    COALESCE(serial, ''),
                    COALESCE(host(ip), ''),
                    COALESCE(mac::text, ''),
                    COALESCE(manufacturer, ''),
                    COALESCE(model, ''),
                    COALESCE(location, ''),
                    COALESCE(status, ''),
                    COALESCE(extra->>'asset_tag', ''),
                    COALESCE((extra->>'network_ports')::int, 0),
                    glpi_date_mod,
                    COALESCE(extra->>'owner', ''),
                    COALESCE(extra->>'owner_group', '')
                FROM net_device
                WHERE {where_sql}
                ORDER BY glpi_id ASC
                """,
                params,
            )
            db_rows = cur.fetchall()

        columns = [field_columns[f] for f in requested]
        projected: list[dict[str, Any]] = []
        for r in db_rows:
            full = {
                "Name": r[0],
                "Serial number": r[1],
                "Hostname": r[0],
                "IP address": r[2],
                "MAC address": r[3],
                "Manufacturer": r[4],
                "Model": r[5],
                "Location": r[6],
                "Status": r[7],
                "Asset tag": r[8],
                "Network ports": int(r[9]),
                "Updated": utc_iso(r[10]) or "",
                "Owner": r[11],
                "Owner group": r[12],
            }
            projected.append({col: full.get(col, "") for col in columns})

        report = generate_report(
            projected,
            reports_dir,
            report_type="network-devices",
            file_format=file_format,
            columns=columns,
        )
        file_path = Path(report["path"])
        file_bytes = file_path.stat().st_size if file_path.exists() else None
        job_id = self.record_report_job(
            report_type="network_device_report",
            params={"query": query, "format": file_format, "fields": requested},
            status="done",
            file_path=str(file_path),
            file_bytes=file_bytes,
            row_count=len(projected),
        )
        if job_id is not None:
            report["job_id"] = job_id
        report["download_path"] = f"/glpi/reports/{file_path.name}"
        return {
            "total_matches": len(projected),
            "returned": min(20, len(projected)),
            "truncated": len(projected) > 20,
            "fields": requested,
            "preview": projected[:20],
            "report": report,
        }
