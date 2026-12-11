from __future__ import annotations

import argparse
import ipaddress
import json
import re
import signal
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
from prometheus_client import Gauge, start_http_server

from .config import Settings
from .glpi_client import (
    GlpiClient,
    GlpiError,
    classify_inventory_source,
    detect_os_family,
    extract_network_rows,
    extract_software_rows,
    extract_storage_rows,
    parse_glpi_bool,
    parse_glpi_datetime,
)
from .reports import cleanup_expired_reports

MAC_RE = re.compile(r"^[0-9a-fA-F]{2}(?:[:-][0-9a-fA-F]{2}){5}$")
DATE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})")

# Prometheus metrics (exposed on SYNC_METRICS_PORT, default 9101)
METRIC_LAG = Gauge("glpi_sync_lag_seconds", "Seconds elapsed since last completed GLPI sync round")
METRIC_LAST_SUCCESS = Gauge("glpi_sync_last_success_timestamp", "Unix timestamp of last fully successful sync round")
METRIC_LAST_COMPLETED = Gauge("glpi_sync_last_completed_at_timestamp", "Unix timestamp of last completed sync round")
METRIC_LAST_ATTEMPT = Gauge("glpi_sync_last_attempt_timestamp", "Unix timestamp of last sync round attempt")
METRIC_ENTITIES_OK = Gauge("glpi_sync_entities_ok", "Number of entities synced successfully in the last round")
METRIC_ENTITIES_TOTAL = Gauge("glpi_sync_entities_total", "Total number of entities in the sync plan")
METRIC_LOCK_HELD = Gauge("glpi_sync_lock_held", "Whether this worker currently holds the pg advisory sync lock")
METRIC_BATCH_OFFSET = Gauge("glpi_sync_batch_offset", "Current pagination batch offset during sync", ["entity"])

METRIC_ENTITIES_TOTAL.set(5)
METRIC_LAG.set(0)
METRIC_LOCK_HELD.set(0)


class RateLimitAbortedError(RuntimeError):
    """Raised after SYNC_RATE_LIMIT_MAX_CONSECUTIVE consecutive HTTP 429 responses."""


def _clean_text(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, dict):
        for k in ("name", "completename", "display_name", "version", "id"):
            if val.get(k) not in (None, "", "NULL"):
                return str(val[k]).strip()
        return None
    text = str(val).strip()
    if not text or text == "NULL":
        return None
    return text


def _clean_dropdown(val: Any) -> str | None:
    """Clean GLPI dropdown values; treat unset integer FK 0 / '0' as None."""
    if val in (None, 0, "0", "", "NULL"):
        return None
    text = _clean_text(val)
    if text in (None, "0"):
        return None
    return text


def _clean_int(val: Any, *, min_val: int, max_val: int) -> int | None:
    if val in (None, "", "NULL"):
        return None
    try:
        n = int(val)
    except (TypeError, ValueError):
        return None
    if n < min_val or n > max_val:
        return None
    return n


def _clean_ip(val: Any) -> str | None:
    text = _clean_text(val)
    if not text:
        return None
    try:
        return str(ipaddress.ip_address(text))
    except ValueError:
        return None


def _clean_mac(val: Any) -> str | None:
    text = _clean_text(val)
    if not text:
        return None
    if MAC_RE.match(text):
        return text.replace("-", ":").lower()
    return None


def _clean_date(val: Any) -> str | None:
    text = _clean_text(val)
    if not text or text.startswith("0000-00-00"):
        return None
    m = DATE_RE.match(text)
    if not m:
        return None
    try:
        datetime.strptime(m.group(1), "%Y-%m-%d")
        return m.group(1)
    except ValueError:
        return None


def _clean_ts(val: Any, fallback: datetime) -> datetime:
    parsed = parse_glpi_datetime(_clean_text(val))
    return parsed if parsed is not None else fallback


def _has_more_pages(page_len: int, offset: int, total: int | None, batch_size: int) -> bool:
    """Pagination stop rule safe against GLPI server-side max range caps."""
    if page_len <= 0:
        return False
    if total is not None:
        return offset < total
    return page_len >= batch_size


def _log(event: str, **fields: Any) -> None:
    payload = {"ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "component": "sync-worker", "event": event, **fields}
    print(json.dumps(payload, ensure_ascii=False, default=str), file=sys.stderr, flush=True)


class GlpiSyncWorker:
    """Single-writer GLPI -> PostgreSQL asset_cache synchronizer."""

    def __init__(self, settings: Settings, stop_event: threading.Event | None = None) -> None:
        self.settings = settings
        self.stop_event = stop_event or threading.Event()
        if not settings.asset_cache_dsn_rw:
            raise ValueError("ASSET_CACHE_DSN is required for sync_worker")
        self.dsn = settings.asset_cache_dsn_rw
        self._last_completed_ts: float | None = None

    def _sleep(self, seconds: float) -> bool:
        """Sleep interruptibly; returns True if stop was requested."""
        return self.stop_event.wait(timeout=max(0.0, seconds))

    def _call_with_backoff(self, fn, *args, **kwargs):
        """Separate 429 rate-limit backoff from 5xx transient backoff per datalayer contract."""
        consecutive_429 = 0
        transient_attempts = 0
        max_429 = self.settings.sync_rate_limit_max_consecutive
        base_429 = self.settings.sync_rate_limit_backoff_base_seconds
        max_backoff = self.settings.sync_max_backoff_seconds

        while True:
            if self.stop_event.is_set():
                raise InterruptedError("Stop requested during GLPI call")
            try:
                return fn(*args, **kwargs)
            except GlpiError as exc:
                if exc.code == "upstream_rate_limited":
                    consecutive_429 += 1
                    if consecutive_429 >= max_429:
                        raise RateLimitAbortedError(
                            f"Aborted sync after {consecutive_429} consecutive HTTP 429 responses"
                        ) from exc
                    wait_s = (
                        exc.retry_after_seconds
                        if exc.retry_after_seconds is not None
                        else min(max_backoff, base_429 * (2 ** (consecutive_429 - 1)))
                    )
                    wait_s = min(float(max_backoff), max(1.0, float(wait_s)))
                    _log("rate_limit_backoff", attempt=consecutive_429, wait_seconds=wait_s)
                    if self._sleep(wait_s):
                        raise InterruptedError("Stop requested during 429 backoff") from exc
                    continue

                if exc.code in ("upstream_unavailable", "upstream_timeout"):
                    transient_attempts += 1
                    if transient_attempts >= 3:
                        raise
                    wait_s = min(float(max_backoff), float(2 ** (transient_attempts - 1)))
                    _log("transient_backoff", attempt=transient_attempts, code=exc.code, wait_seconds=wait_s)
                    if self._sleep(wait_s):
                        raise InterruptedError("Stop requested during 5xx backoff") from exc
                    continue

                raise

    def _update_sync_state(
        self,
        conn: psycopg.Connection,
        *,
        entity: str,
        status: str,
        watermark: datetime | None = None,
        rows_last_run: int | None = None,
        rows_total: int | None = None,
        resume_offset: int | None = None,
        error: str | None = None,
    ) -> None:
        now = datetime.now(timezone.utc)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO sync_state (
                    entity, last_glpi_date_mod, last_sync_at, last_sync_status,
                    last_error, rows_last_run, rows_total, resume_offset
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (entity) DO UPDATE SET
                    last_glpi_date_mod = COALESCE(EXCLUDED.last_glpi_date_mod, sync_state.last_glpi_date_mod),
                    last_sync_at = EXCLUDED.last_sync_at,
                    last_sync_status = EXCLUDED.last_sync_status,
                    last_error = EXCLUDED.last_error,
                    rows_last_run = COALESCE(EXCLUDED.rows_last_run, sync_state.rows_last_run),
                    rows_total = COALESCE(EXCLUDED.rows_total, sync_state.rows_total),
                    resume_offset = EXCLUDED.resume_offset
                """,
                (entity, watermark, now, status, error, rows_last_run, rows_total, resume_offset),
            )
        conn.commit()

    def _fetch_lookup_table(self, client: GlpiClient, itemtype: str) -> dict[int, str]:
        """Load a small GLPI lookup table (OperatingSystem, OperatingSystemVersion, Filesystem)."""
        table: dict[int, str] = {}
        offset = 0
        batch_size = min(5000, self.settings.sync_relational_batch_size)
        while not self.stop_event.is_set():
            try:
                page, total = self._call_with_backoff(
                    client.list_itemtype_page,
                    itemtype,
                    limit=batch_size,
                    offset=offset,
                    include_deleted=False,
                    expand_dropdowns=False,
                )
            except GlpiError as exc:
                if exc.http_status in (400, 404):
                    _log("lookup_endpoint_unavailable", itemtype=itemtype, detail=str(exc))
                    break
                raise
            if not page:
                break
            for row in page:
                rid = _clean_int(row.get("id"), min_val=1, max_val=2_000_000_000)
                rname = _clean_text(row.get("name"))
                if rid is not None and rname:
                    table[rid] = rname
            offset += len(page)
            if not _has_more_pages(len(page), offset, total, batch_size):
                break
        return table

    def _fetch_os_map(self, client: GlpiClient) -> dict[int, tuple[str | None, str | None]]:
        """Load GLPI 12 /Item_OperatingSystem mapped to (os_name, os_version) per Computer id."""
        os_names = self._fetch_lookup_table(client, "OperatingSystem")
        os_vers = self._fetch_lookup_table(client, "OperatingSystemVersion")
        if not os_names and not os_vers:
            return {}

        os_by_comp: dict[int, tuple[str | None, str | None]] = {}
        offset = 0
        batch_size = min(5000, self.settings.sync_relational_batch_size)
        while not self.stop_event.is_set():
            try:
                page, total = self._call_with_backoff(
                    client.list_itemtype_page,
                    "Item_OperatingSystem",
                    limit=batch_size,
                    offset=offset,
                    include_deleted=False,
                    expand_dropdowns=False,
                )
            except GlpiError as exc:
                if exc.http_status in (400, 404):
                    _log("item_os_endpoint_unavailable", detail=str(exc))
                    break
                raise
            if not page:
                break
            for row in page:
                if str(row.get("itemtype") or "Computer").strip().lower() != "computer":
                    continue
                cid = _clean_int(row.get("items_id"), min_val=1, max_val=2_000_000_000)
                if cid is None:
                    continue
                os_id = _clean_int(row.get("operatingsystems_id"), min_val=1, max_val=2_000_000_000)
                ver_id = _clean_int(row.get("operatingsystemversions_id"), min_val=1, max_val=2_000_000_000)
                os_name = os_names.get(os_id) if os_id else None
                os_ver = os_vers.get(ver_id) if ver_id else None
                if os_name or os_ver:
                    os_by_comp[cid] = (os_name, os_ver)
            offset += len(page)
            if not _has_more_pages(len(page), offset, total, batch_size):
                break
        _log("os_map_loaded", computers=len(os_by_comp), os_catalog=len(os_names), os_versions=len(os_vers))
        return os_by_comp

    def _fetch_agents_map(self, client: GlpiClient) -> dict[int, dict[str, Any]]:
        """Load GLPI 12 native /Agent records keyed by linked Computer id (expand_dropdowns=False)."""
        agents_by_comp: dict[int, dict[str, Any]] = {}
        offset = 0
        batch_size = min(5000, self.settings.sync_relational_batch_size)
        while not self.stop_event.is_set():
            try:
                page, total = self._call_with_backoff(
                    client.list_agents,
                    offset=offset,
                    limit=batch_size,
                    expand_dropdowns=False,
                )
            except GlpiError as exc:
                if exc.http_status in (400, 404):
                    _log("agent_endpoint_unavailable", detail=str(exc))
                    break
                raise
            if not page:
                break
            for ag in page:
                if str(ag.get("itemtype") or "Computer").lower() != "computer":
                    continue
                cid = _clean_int(ag.get("items_id"), min_val=1, max_val=2_000_000_000)
                if cid is None:
                    continue
                ver = _clean_text(ag.get("version"))
                last_contact = parse_glpi_datetime(_clean_text(ag.get("last_contact")))
                existing = agents_by_comp.get(cid)
                if existing is None or (
                    last_contact is not None
                    and (existing["last_contact"] is None or last_contact > existing["last_contact"])
                ):
                    agents_by_comp[cid] = {
                        "version": ver or (existing["version"] if existing else None),
                        "last_contact": last_contact or (existing["last_contact"] if existing else None),
                        "tag": _clean_text(ag.get("tag")),
                    }
            offset += len(page)
            if not _has_more_pages(len(page), offset, total, batch_size):
                break
        _log("agents_loaded", count=len(agents_by_comp))
        return agents_by_comp

    def _fetch_ipaddresses_map(self, client: GlpiClient) -> dict[str, dict[int, list[str]]]:
        """Fallback loader for GLPI /IPAddress by mainitemtype+mainitems_id (covers soft-deleted NetworkName)."""
        ips_by_type: dict[str, dict[int, list[str]]] = {"computer": {}, "networkequipment": {}}
        offset = 0
        batch_size = min(5000, self.settings.sync_relational_batch_size)
        while not self.stop_event.is_set():
            try:
                page, total = self._call_with_backoff(
                    client.list_itemtype_page,
                    "IPAddress",
                    limit=batch_size,
                    offset=offset,
                    include_deleted=False,
                    expand_dropdowns=False,
                )
            except GlpiError as exc:
                if exc.http_status in (400, 404):
                    _log("ipaddress_endpoint_unavailable", detail=str(exc))
                    break
                raise
            if not page:
                break
            for row in page:
                mtype = str(row.get("mainitemtype") or "").strip().lower()
                if mtype not in ips_by_type:
                    continue
                iid = _clean_int(row.get("mainitems_id"), min_val=1, max_val=2_000_000_000)
                ip_val = _clean_ip(row.get("name"))
                if iid is None or not ip_val or ip_val in ("127.0.0.1", "::1", "0.0.0.0"):
                    continue
                bucket = ips_by_type[mtype].setdefault(iid, [])
                if ip_val not in bucket:
                    bucket.append(ip_val)
            offset += len(page)
            if not _has_more_pages(len(page), offset, total, batch_size):
                break
        _log(
            "ipaddresses_fallback_loaded",
            computers=len(ips_by_type["computer"]),
            net_devices=len(ips_by_type["networkequipment"]),
        )
        return ips_by_type

    def _upsert_computer_batch(
        self,
        conn: psycopg.Connection,
        batch: list[dict[str, Any]],
        agents_map: dict[int, dict[str, Any]],
        fallback_ts: datetime,
        ips_map: dict[int, list[str]] | None = None,
        os_map: dict[int, tuple[str | None, str | None]] | None = None,
        *,
        sync_disks: bool = True,
        sync_softwares: bool = True,
    ) -> tuple[int, int, int, int, datetime | None]:
        """Atomically upsert assets + upsert-then-delete child net_iface/disk/software in one txn."""
        asset_rows: list[tuple[Any, ...]] = []
        iface_rows: list[tuple[Any, ...]] = []
        disk_rows: list[tuple[Any, ...]] = []
        sw_rows: list[tuple[Any, ...]] = []
        asset_ids: list[int] = []
        max_mod: datetime | None = None
        now = datetime.now(timezone.utc)

        for item in batch:
            cid = _clean_int(item.get("id"), min_val=1, max_val=2_000_000_000)
            if cid is None:
                continue
            asset_ids.append(cid)
            name = _clean_text(item.get("name")) or f"computer-{cid}"
            has_agent = cid in agents_map
            ag = agents_map.get(cid) or {}
            agent_ver = ag.get("version") or _clean_text(item.get("agent_version"))
            inv_dt = parse_glpi_datetime(_clean_text(item.get("last_inventory_update")))
            ag_dt = ag.get("last_contact")
            if inv_dt and ag_dt:
                last_inv = max(inv_dt, ag_dt)
            else:
                last_inv = inv_dt or ag_dt

            is_dynamic = parse_glpi_bool(item.get("is_dynamic"))
            update_source = (
                _clean_dropdown(item.get("update_source"))
                or _clean_dropdown(item.get("autoupdatesystems_id"))
            )
            inv_source = classify_inventory_source(
                is_dynamic=is_dynamic,
                update_source=update_source,
                has_agent=has_agent,
                agent_version=agent_ver,
                has_last_inventory=last_inv is not None,
            )

            date_mod = _clean_ts(item.get("date_mod") or item.get("date_creation"), fallback_ts)
            if max_mod is None or date_mod > max_mod:
                max_mod = date_mod

            rel_os_name, rel_os_ver = (os_map or {}).get(cid, (None, None))
            os_name = (
                _clean_dropdown(item.get("operating_system"))
                or _clean_dropdown(item.get("operatingsystems_id"))
                or rel_os_name
            )
            os_ver = (
                _clean_dropdown(item.get("os_version"))
                or _clean_dropdown(item.get("operatingsystemversions_id"))
                or rel_os_ver
            )
            os_family = detect_os_family({**item, "operating_system": os_name or ""})
            owner_val = (
                _clean_dropdown(item.get("owner"))
                or _clean_dropdown(item.get("users_id_tech"))
                or _clean_dropdown(item.get("users_id"))
                or _clean_dropdown(item.get("contact"))
                or ""
            )
            owner_group_val = (
                _clean_dropdown(item.get("owner_group"))
                or _clean_dropdown(item.get("groups_id_tech"))
                or _clean_dropdown(item.get("groups_id"))
                or ""
            )
            owner_email_val = _clean_text(item.get("owner_email")) or ""
            contact_txt = _clean_text(item.get("contact")) or ""
            if not owner_email_val and "@" in contact_txt:
                owner_email_val = contact_txt
            extra = {
                "operating_system": os_name or "",
                "os_arch": _clean_dropdown(item.get("os_arch")) or "",
                "entity": _clean_dropdown(item.get("entity") or item.get("entities_id")) or "",
                "type": _clean_dropdown(item.get("type") or item.get("computertypes_id")) or "",
                "asset_tag": _clean_text(item.get("otherserial")) or "",
                "agent_tag": ag.get("tag") or "",
                "owner": owner_val,
                "owner_group": owner_group_val,
                "owner_email": owner_email_val,
                "inventory_source": inv_source,
                "is_dynamic": is_dynamic,
                "update_source": update_source or "",
                "has_agent": has_agent,
            }
            asset_rows.append((
                cid,
                name,
                _clean_text(item.get("serial")),
                _clean_text(item.get("uuid")),
                os_family,
                os_ver,
                _clean_dropdown(item.get("location") or item.get("locations_id")),
                _clean_dropdown(item.get("status") or item.get("states_id")),
                agent_ver,
                _clean_dropdown(item.get("manufacturer") or item.get("manufacturers_id")),
                _clean_dropdown(item.get("model") or item.get("computermodels_id")),
                _clean_int(item.get("cpu_cores"), min_val=0, max_val=32767),
                _clean_int(item.get("memory_mb"), min_val=0, max_val=2_147_483_647),
                last_inv,
                date_mod,
                now,
                False,
                json.dumps(extra, ensure_ascii=False),
            ))

            # Child 1: Network interfaces (dedupe on (asset_glpi_id, iface_name, mac))
            seen_ifaces: set[tuple[str | None, str | None]] = set()
            comp_ifaces: list[list[Any]] = []
            comp_ips: set[str] = set()
            first_ip_marked = False
            for net in extract_network_rows(item):
                iface_name = _clean_text(net.get("name"))
                ip_val = _clean_ip(net.get("ip"))
                mac_val = _clean_mac(net.get("mac"))
                if not iface_name and not ip_val and not mac_val:
                    continue
                key = (iface_name, mac_val)
                if key in seen_ifaces:
                    continue
                seen_ifaces.add(key)
                is_primary = bool(ip_val and not first_ip_marked)
                if is_primary:
                    first_ip_marked = True
                if ip_val:
                    comp_ips.add(ip_val)
                comp_ifaces.append([cid, iface_name, ip_val, mac_val, None, is_primary, now])

            # Merge fallback IPs from /IPAddress (covers GLPI 12 soft-deleted NetworkName)
            for fb_ip in (ips_map or {}).get(cid, []):
                if fb_ip in comp_ips:
                    continue
                attached = False
                for entry in comp_ifaces:
                    if entry[2] is None and (entry[1] or "").lower() != "lo":
                        entry[2] = fb_ip
                        if not first_ip_marked:
                            entry[5] = True
                            first_ip_marked = True
                        attached = True
                        break
                if not attached:
                    fb_name = f"mgmt{len(comp_ifaces)}"
                    if (fb_name, None) not in seen_ifaces:
                        seen_ifaces.add((fb_name, None))
                        is_p = not first_ip_marked
                        if is_p:
                            first_ip_marked = True
                        comp_ifaces.append([cid, fb_name, fb_ip, None, None, is_p, now])
                comp_ips.add(fb_ip)

            iface_rows.extend(tuple(entry) for entry in comp_ifaces)

            # Child 2: Disks (dedupe on (asset_glpi_id, device, mount_point))
            if sync_disks:
                seen_disks: set[tuple[str | None, str | None]] = set()
                for dk in extract_storage_rows(item):
                    dev = _clean_text(dk.get("name"))
                    mnt = _clean_text(dk.get("mount"))
                    if not dev and not mnt:
                        continue
                    dkey = (dev, mnt)
                    if dkey in seen_disks:
                        continue
                    seen_disks.add(dkey)
                    disk_rows.append((
                        cid,
                        dev,
                        mnt,
                        _clean_int(dk.get("total"), min_val=0, max_val=9_000_000_000_000),
                        _clean_int(dk.get("free"), min_val=0, max_val=9_000_000_000_000),
                        _clean_text(dk.get("filesystem") or dk.get("type")),
                        now,
                    ))

            # Child 3: Softwares (dedupe on (asset_glpi_id, glpi_id, version))
            if sync_softwares:
                raw_sws = item.get("softwares") if item.get("softwares") is not None else item.get("_softwares")
                seen_sw: set[tuple[int, str | None]] = set()
                if isinstance(raw_sws, list):
                    for idx, sw in enumerate(raw_sws, start=1):
                        if not isinstance(sw, dict):
                            continue
                        sw_name = _clean_text(sw.get("name") or sw.get("Display name"))
                        if not sw_name:
                            continue
                        sw_id = _clean_int(sw.get("softwares_id") or sw.get("id"), min_val=1, max_val=2_000_000_000) or idx
                        sw_ver = _clean_text(sw.get("version") or sw.get("Version"))
                        skey = (sw_id, sw_ver)
                        if skey in seen_sw:
                            continue
                        seen_sw.add(skey)
                        sw_mod = _clean_ts(sw.get("date_mod") or sw.get("Updated"), date_mod)
                        sw_rows.append((
                            sw_id,
                            cid,
                            sw_name,
                            sw_ver,
                            _clean_text(sw.get("vendor") or sw.get("Discovery model")),
                            _clean_date(sw.get("install_date")),
                            sw_mod,
                            now,
                        ))
                else:
                    for idx, sw in enumerate(extract_software_rows(item), start=1):
                        sw_name = _clean_text(sw.get("Display name"))
                        if not sw_name:
                            continue
                        sw_ver = _clean_text(sw.get("Version"))
                        skey = (idx, sw_ver)
                        if skey in seen_sw:
                            continue
                        seen_sw.add(skey)
                        sw_mod = _clean_ts(sw.get("Updated"), date_mod)
                        sw_rows.append((
                            idx,
                            cid,
                            sw_name,
                            sw_ver,
                            _clean_text(sw.get("Discovery model")),
                            None,
                            sw_mod,
                            now,
                        ))

        if not asset_ids:
            return 0, 0, 0, 0, max_mod

        with conn.cursor() as cur:
            # 1) Upsert assets (skip no-op updates via IS DISTINCT FROM to avoid dead tuples)
            cur.executemany(
                """
                INSERT INTO asset (
                    glpi_id, name, serial, uuid, os_family, os_version, location, status,
                    agent_version, manufacturer, model, cpu_cores, memory_mb,
                    last_inventory_at, glpi_date_mod, synced_at, is_deleted, extra
                )
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                ON CONFLICT (glpi_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    serial = EXCLUDED.serial,
                    uuid = EXCLUDED.uuid,
                    os_family = EXCLUDED.os_family,
                    os_version = EXCLUDED.os_version,
                    location = EXCLUDED.location,
                    status = EXCLUDED.status,
                    agent_version = EXCLUDED.agent_version,
                    manufacturer = EXCLUDED.manufacturer,
                    model = EXCLUDED.model,
                    cpu_cores = EXCLUDED.cpu_cores,
                    memory_mb = EXCLUDED.memory_mb,
                    last_inventory_at = EXCLUDED.last_inventory_at,
                    glpi_date_mod = EXCLUDED.glpi_date_mod,
                    synced_at = EXCLUDED.synced_at,
                    is_deleted = false,
                    extra = EXCLUDED.extra
                WHERE (
                    asset.name, asset.serial, asset.uuid, asset.os_family, asset.os_version,
                    asset.location, asset.status, asset.agent_version, asset.manufacturer,
                    asset.model, asset.cpu_cores, asset.memory_mb, asset.last_inventory_at,
                    asset.glpi_date_mod, asset.is_deleted, asset.extra
                ) IS DISTINCT FROM (
                    EXCLUDED.name, EXCLUDED.serial, EXCLUDED.uuid, EXCLUDED.os_family, EXCLUDED.os_version,
                    EXCLUDED.location, EXCLUDED.status, EXCLUDED.agent_version, EXCLUDED.manufacturer,
                    EXCLUDED.model, EXCLUDED.cpu_cores, EXCLUDED.memory_mb, EXCLUDED.last_inventory_at,
                    EXCLUDED.glpi_date_mod, false, EXCLUDED.extra
                )
                """,
                asset_rows,
            )

            # 2) Net interfaces: TEMP + COPY + UPSERT THEN DELETE diff (atomic!)
            cur.execute(
                """
                CREATE TEMP TABLE tmp_net_iface (
                    asset_glpi_id BIGINT,
                    iface_name TEXT,
                    ip INET,
                    mac MACADDR,
                    netmask CIDR,
                    is_primary BOOLEAN,
                    synced_at TIMESTAMPTZ
                ) ON COMMIT DROP
                """
            )
            if iface_rows:
                with cur.copy(
                    "COPY tmp_net_iface (asset_glpi_id, iface_name, ip, mac, netmask, is_primary, synced_at) FROM STDIN"
                ) as cp:
                    for row in iface_rows:
                        cp.write_row(row)
                cur.execute(
                    """
                    INSERT INTO net_iface (asset_glpi_id, iface_name, ip, mac, netmask, is_primary, synced_at)
                    SELECT asset_glpi_id, iface_name, ip, mac, netmask, is_primary, synced_at
                    FROM tmp_net_iface
                    ON CONFLICT ON CONSTRAINT uq_netiface DO UPDATE SET
                        ip = EXCLUDED.ip,
                        netmask = EXCLUDED.netmask,
                        is_primary = EXCLUDED.is_primary,
                        synced_at = EXCLUDED.synced_at
                    WHERE (net_iface.ip, net_iface.netmask, net_iface.is_primary)
                       IS DISTINCT FROM (EXCLUDED.ip, EXCLUDED.netmask, EXCLUDED.is_primary)
                    """
                )
            cur.execute(
                """
                DELETE FROM net_iface n
                WHERE n.asset_glpi_id = ANY(%s)
                  AND NOT EXISTS (
                      SELECT 1 FROM tmp_net_iface t
                      WHERE t.asset_glpi_id = n.asset_glpi_id
                        AND t.iface_name IS NOT DISTINCT FROM n.iface_name
                        AND t.mac IS NOT DISTINCT FROM n.mac
                  )
                """,
                (asset_ids,),
            )

            # 3) Disks: TEMP + COPY + UPSERT THEN DELETE diff (only when embedded in /Computer)
            if sync_disks:
                cur.execute(
                    """
                    CREATE TEMP TABLE tmp_disk (
                        asset_glpi_id BIGINT,
                        device TEXT,
                        mount_point TEXT,
                        total_mb BIGINT,
                        free_mb BIGINT,
                        fs_type TEXT,
                        synced_at TIMESTAMPTZ
                    ) ON COMMIT DROP
                    """
                )
                if disk_rows:
                    with cur.copy(
                        "COPY tmp_disk (asset_glpi_id, device, mount_point, total_mb, free_mb, fs_type, synced_at) FROM STDIN"
                    ) as cp:
                        for row in disk_rows:
                            cp.write_row(row)
                    cur.execute(
                        """
                        INSERT INTO disk (asset_glpi_id, device, mount_point, total_mb, free_mb, fs_type, synced_at)
                        SELECT asset_glpi_id, device, mount_point, total_mb, free_mb, fs_type, synced_at
                        FROM tmp_disk
                        ON CONFLICT ON CONSTRAINT uq_disk DO UPDATE SET
                            total_mb = EXCLUDED.total_mb,
                            free_mb = EXCLUDED.free_mb,
                            fs_type = EXCLUDED.fs_type,
                            synced_at = EXCLUDED.synced_at
                        WHERE (disk.total_mb, disk.free_mb, disk.fs_type)
                           IS DISTINCT FROM (EXCLUDED.total_mb, EXCLUDED.free_mb, EXCLUDED.fs_type)
                        """
                    )
                cur.execute(
                    """
                    DELETE FROM disk d
                    WHERE d.asset_glpi_id = ANY(%s)
                      AND NOT EXISTS (
                          SELECT 1 FROM tmp_disk t
                          WHERE t.asset_glpi_id = d.asset_glpi_id
                            AND t.device IS NOT DISTINCT FROM d.device
                            AND t.mount_point IS NOT DISTINCT FROM d.mount_point
                      )
                    """,
                    (asset_ids,),
                )

            # 4) Software: TEMP + COPY + UPSERT THEN DELETE diff (only when embedded in /Computer)
            if sync_softwares:
                cur.execute(
                    """
                    CREATE TEMP TABLE tmp_software (
                        glpi_id BIGINT,
                        asset_glpi_id BIGINT,
                        name TEXT,
                        version TEXT,
                        vendor TEXT,
                        install_date DATE,
                        glpi_date_mod TIMESTAMPTZ,
                        synced_at TIMESTAMPTZ
                    ) ON COMMIT DROP
                    """
                )
                if sw_rows:
                    with cur.copy(
                        "COPY tmp_software (glpi_id, asset_glpi_id, name, version, vendor, install_date, glpi_date_mod, synced_at) FROM STDIN"
                    ) as cp:
                        for row in sw_rows:
                            cp.write_row(row)
                    cur.execute(
                        """
                        INSERT INTO software (glpi_id, asset_glpi_id, name, version, vendor, install_date, glpi_date_mod, synced_at)
                        SELECT glpi_id, asset_glpi_id, name, version, vendor, install_date, glpi_date_mod, synced_at
                        FROM tmp_software
                        ON CONFLICT ON CONSTRAINT uq_software DO UPDATE SET
                            name = EXCLUDED.name,
                            vendor = EXCLUDED.vendor,
                            install_date = EXCLUDED.install_date,
                            glpi_date_mod = EXCLUDED.glpi_date_mod,
                            synced_at = EXCLUDED.synced_at
                        WHERE (software.name, software.vendor, software.install_date, software.glpi_date_mod)
                           IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.vendor, EXCLUDED.install_date, EXCLUDED.glpi_date_mod)
                        """
                    )
                cur.execute(
                    """
                    DELETE FROM software s
                    WHERE s.asset_glpi_id = ANY(%s)
                      AND NOT EXISTS (
                          SELECT 1 FROM tmp_software t
                          WHERE t.asset_glpi_id = s.asset_glpi_id
                            AND t.glpi_id = s.glpi_id
                            AND t.version IS NOT DISTINCT FROM s.version
                      )
                    """,
                    (asset_ids,),
                )

        conn.commit()
        return len(asset_ids), len(iface_rows), len(disk_rows), len(sw_rows), max_mod

    def _sync_disks_relational(
        self,
        conn: psycopg.Connection,
        client: GlpiClient,
        valid_asset_ids: set[int],
        asset_name_to_id: dict[str, int],
    ) -> int:
        """Real GLPI 12 fallback: paginate /Item_Disk (expand_dropdowns=False) + /Filesystem lookup."""
        t0 = time.monotonic()
        batch_size = min(5000, self.settings.sync_relational_batch_size)
        sleep_s = self.settings.sync_relational_sleep
        fs_map = self._fetch_lookup_table(client, "Filesystem")
        offset = 0
        now = datetime.now(timezone.utc)
        seen_disks: set[tuple[int, str | None, str | None]] = set()
        disk_rows: list[tuple[Any, ...]] = []
        endpoint_ok = False

        while not self.stop_event.is_set():
            METRIC_BATCH_OFFSET.labels(entity="disk").set(offset)
            try:
                page, total = self._call_with_backoff(
                    client.list_itemtype_page,
                    "Item_Disk",
                    limit=batch_size,
                    offset=offset,
                    include_deleted=False,
                    expand_dropdowns=False,
                )
                endpoint_ok = True
            except GlpiError as exc:
                if exc.http_status in (400, 404) and offset == 0:
                    _log("item_disk_endpoint_unavailable", detail=str(exc))
                    return 0
                raise
            if not page:
                break

            for row in page:
                if str(row.get("itemtype") or "Computer").strip().lower() != "computer":
                    continue
                cid = _clean_int(row.get("items_id"), min_val=1, max_val=2_000_000_000)
                if cid is None:
                    cname = _clean_text(row.get("items_id"))
                    if cname:
                        cid = asset_name_to_id.get(cname)
                if cid is None or cid not in valid_asset_ids:
                    continue
                dev = _clean_text(row.get("device") or row.get("name"))
                mnt = _clean_text(row.get("mountpoint") or row.get("mount_point"))
                if not dev and not mnt:
                    continue
                dkey = (cid, dev, mnt)
                if dkey in seen_disks:
                    continue
                seen_disks.add(dkey)
                raw_fs = row.get("filesystems_id")
                fs_id = _clean_int(raw_fs, min_val=1, max_val=2_000_000_000)
                fs_name = fs_map.get(fs_id) if fs_id is not None else _clean_dropdown(raw_fs or row.get("filesystem"))
                disk_rows.append((
                    cid,
                    dev,
                    mnt,
                    _clean_int(row.get("totalsize"), min_val=0, max_val=9_000_000_000_000),
                    _clean_int(row.get("freesize"), min_val=0, max_val=9_000_000_000_000),
                    fs_name,
                    now,
                ))

            offset += len(page)
            if not _has_more_pages(len(page), offset, total, batch_size):
                break
            if sleep_s > 0 and self._sleep(sleep_s):
                raise InterruptedError("Stop requested during relational disk sync")

        if not endpoint_ok:
            return 0

        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TEMP TABLE tmp_disk_all (
                        asset_glpi_id BIGINT,
                        device TEXT,
                        mount_point TEXT,
                        total_mb BIGINT,
                        free_mb BIGINT,
                        fs_type TEXT,
                        synced_at TIMESTAMPTZ
                    ) ON COMMIT DROP
                    """
                )
                if disk_rows:
                    with cur.copy(
                        "COPY tmp_disk_all (asset_glpi_id, device, mount_point, total_mb, free_mb, fs_type, synced_at) FROM STDIN"
                    ) as cp:
                        for r in disk_rows:
                            cp.write_row(r)
                    cur.execute("ANALYZE tmp_disk_all")
                    cur.execute(
                        """
                        INSERT INTO disk (asset_glpi_id, device, mount_point, total_mb, free_mb, fs_type, synced_at)
                        SELECT asset_glpi_id, device, mount_point, total_mb, free_mb, fs_type, synced_at
                        FROM tmp_disk_all
                        ON CONFLICT ON CONSTRAINT uq_disk DO UPDATE SET
                            total_mb = EXCLUDED.total_mb,
                            free_mb = EXCLUDED.free_mb,
                            fs_type = EXCLUDED.fs_type,
                            synced_at = EXCLUDED.synced_at
                        WHERE (disk.total_mb, disk.free_mb, disk.fs_type)
                           IS DISTINCT FROM (EXCLUDED.total_mb, EXCLUDED.free_mb, EXCLUDED.fs_type)
                        """
                    )
                cur.execute(
                    """
                    DELETE FROM disk d
                    WHERE NOT EXISTS (
                        SELECT 1 FROM tmp_disk_all t
                        WHERE t.asset_glpi_id = d.asset_glpi_id
                          AND t.device IS NOT DISTINCT FROM d.device
                          AND t.mount_point IS NOT DISTINCT FROM d.mount_point
                    )
                    """
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

        _log("disks_relational_synced", rows=len(disk_rows), elapsed_s=round(time.monotonic() - t0, 2))
        return len(disk_rows)

    def _sync_softwares_relational(
        self,
        conn: psycopg.Connection,
        client: GlpiClient,
        valid_asset_ids: set[int],
        asset_date_mod: dict[int, datetime],
        fallback_ts: datetime,
    ) -> tuple[int, datetime | None]:
        """Real GLPI 12 fallback: paginate /Software + /SoftwareVersion + /Item_SoftwareVersion (zero N+1)."""
        t0 = time.monotonic()
        batch_size = min(5000, self.settings.sync_relational_batch_size)
        sleep_s = self.settings.sync_relational_sleep
        now = datetime.now(timezone.utc)

        # 1) Software catalog (/Software with expand_dropdowns=True for vendor name)
        sw_catalog: dict[int, tuple[str, str | None]] = {}
        offset = 0
        while not self.stop_event.is_set():
            page, total = self._call_with_backoff(
                client.list_itemtype_page,
                "Software",
                limit=batch_size,
                offset=offset,
                include_deleted=False,
                expand_dropdowns=True,
            )
            if not page:
                break
            for row in page:
                sw_id = _clean_int(row.get("id"), min_val=1, max_val=2_000_000_000)
                sw_name = _clean_text(row.get("name"))
                if sw_id is None or not sw_name:
                    continue
                vendor = _clean_dropdown(row.get("manufacturers_id") or row.get("vendor"))
                sw_catalog[sw_id] = (sw_name, vendor)
            offset += len(page)
            if not _has_more_pages(len(page), offset, total, batch_size):
                break
            if sleep_s > 0 and self._sleep(sleep_s):
                raise InterruptedError("Stop requested during Software catalog sync")

        # 2) SoftwareVersion (/SoftwareVersion with expand_dropdowns=False to keep integer softwares_id)
        sw_versions: dict[int, tuple[int, str | None, datetime | None]] = {}
        offset = 0
        while not self.stop_event.is_set():
            page, total = self._call_with_backoff(
                client.list_itemtype_page,
                "SoftwareVersion",
                limit=batch_size,
                offset=offset,
                include_deleted=False,
                expand_dropdowns=False,
            )
            if not page:
                break
            for row in page:
                sv_id = _clean_int(row.get("id"), min_val=1, max_val=2_000_000_000)
                sw_id = _clean_int(row.get("softwares_id"), min_val=1, max_val=2_000_000_000)
                if sv_id is None or sw_id is None:
                    continue
                ver_name = _clean_text(row.get("name"))
                sv_mod = parse_glpi_datetime(_clean_text(row.get("date_mod")))
                sw_versions[sv_id] = (sw_id, ver_name, sv_mod)
            offset += len(page)
            if not _has_more_pages(len(page), offset, total, batch_size):
                break
            if sleep_s > 0 and self._sleep(sleep_s):
                raise InterruptedError("Stop requested during SoftwareVersion sync")

        _log(
            "software_metadata_loaded",
            catalog_count=len(sw_catalog),
            version_count=len(sw_versions),
            elapsed_s=round(time.monotonic() - t0, 2),
        )

        # 3) Stream Item_SoftwareVersion (fallback Computer_SoftwareVersion) into TEMP table via COPY
        endpoint = "Item_SoftwareVersion"
        offset = 0
        streamed_rows = 0
        max_sw_mod: datetime | None = None

        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TEMP TABLE tmp_software_all (
                        glpi_id BIGINT,
                        asset_glpi_id BIGINT,
                        name TEXT,
                        version TEXT,
                        vendor TEXT,
                        install_date DATE,
                        glpi_date_mod TIMESTAMPTZ,
                        synced_at TIMESTAMPTZ
                    ) ON COMMIT DROP
                    """
                )

                while not self.stop_event.is_set():
                    METRIC_BATCH_OFFSET.labels(entity="software").set(offset)
                    try:
                        page, total = self._call_with_backoff(
                            client.list_itemtype_page,
                            endpoint,
                            limit=batch_size,
                            offset=offset,
                            include_deleted=False,
                            expand_dropdowns=False,
                        )
                    except GlpiError as exc:
                        if exc.http_status in (400, 404) and offset == 0 and endpoint == "Item_SoftwareVersion":
                            _log("item_softwareversion_fallback", detail=str(exc), next_endpoint="Computer_SoftwareVersion")
                            endpoint = "Computer_SoftwareVersion"
                            continue
                        if exc.http_status in (400, 404) and offset == 0:
                            _log("software_relational_endpoint_unavailable", endpoint=endpoint, detail=str(exc))
                            conn.rollback()
                            return 0, None
                        raise

                    if not page:
                        break

                    page_rows: list[tuple[Any, ...]] = []
                    for row in page:
                        itype = row.get("itemtype")
                        if itype is not None and str(itype).strip().lower() != "computer":
                            continue
                        cid = _clean_int(
                            row.get("items_id") if row.get("items_id") is not None else row.get("computers_id"),
                            min_val=1,
                            max_val=2_000_000_000,
                        )
                        if cid is None or cid not in valid_asset_ids:
                            continue
                        sv_id = _clean_int(row.get("softwareversions_id"), min_val=1, max_val=2_000_000_000)
                        if sv_id is None:
                            continue
                        sv_meta = sw_versions.get(sv_id)
                        if sv_meta is None:
                            continue
                        sw_id, ver_name, sv_mod = sv_meta
                        cat_meta = sw_catalog.get(sw_id)
                        if cat_meta is None:
                            continue
                        sw_name, vendor = cat_meta
                        inst_dt = _clean_date(row.get("date_install") or row.get("install_date"))
                        sw_mod = (
                            parse_glpi_datetime(_clean_text(row.get("date_mod")))
                            or sv_mod
                            or asset_date_mod.get(cid)
                            or fallback_ts
                        )
                        if max_sw_mod is None or sw_mod > max_sw_mod:
                            max_sw_mod = sw_mod
                        page_rows.append((sw_id, cid, sw_name, ver_name, vendor, inst_dt, sw_mod, now))

                    if page_rows:
                        with cur.copy(
                            "COPY tmp_software_all (glpi_id, asset_glpi_id, name, version, vendor, install_date, glpi_date_mod, synced_at) FROM STDIN"
                        ) as cp:
                            for r in page_rows:
                                cp.write_row(r)
                        streamed_rows += len(page_rows)

                    offset += len(page)
                    if not _has_more_pages(len(page), offset, total, batch_size):
                        break
                    if sleep_s > 0 and self._sleep(sleep_s):
                        raise InterruptedError("Stop requested during relational software sync")

                cur.execute("ANALYZE tmp_software_all")
                if streamed_rows > 0:
                    cur.execute(
                        """
                        INSERT INTO software (glpi_id, asset_glpi_id, name, version, vendor, install_date, glpi_date_mod, synced_at)
                        SELECT DISTINCT ON (asset_glpi_id, glpi_id, version)
                            glpi_id, asset_glpi_id, name, version, vendor, install_date, glpi_date_mod, synced_at
                        FROM tmp_software_all
                        ORDER BY asset_glpi_id, glpi_id, version, glpi_date_mod DESC, install_date DESC NULLS LAST
                        ON CONFLICT ON CONSTRAINT uq_software DO UPDATE SET
                            name = EXCLUDED.name,
                            vendor = EXCLUDED.vendor,
                            install_date = EXCLUDED.install_date,
                            glpi_date_mod = EXCLUDED.glpi_date_mod,
                            synced_at = EXCLUDED.synced_at
                        WHERE (software.name, software.vendor, software.install_date, software.glpi_date_mod)
                           IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.vendor, EXCLUDED.install_date, EXCLUDED.glpi_date_mod)
                        """
                    )
                cur.execute(
                    """
                    DELETE FROM software s
                    WHERE NOT EXISTS (
                        SELECT 1 FROM tmp_software_all t
                        WHERE t.asset_glpi_id = s.asset_glpi_id
                          AND t.glpi_id = s.glpi_id
                          AND t.version IS NOT DISTINCT FROM s.version
                    )
                    """
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

        _log(
            "software_relational_synced",
            endpoint=endpoint,
            catalog_count=len(sw_catalog),
            version_count=len(sw_versions),
            rows_streamed=streamed_rows,
            elapsed_s=round(time.monotonic() - t0, 2),
        )
        return streamed_rows, max_sw_mod

    def _should_sync_software(self, conn: psycopg.Connection) -> tuple[bool, float | None]:
        """Decide whether full relational software sync is due based on SYNC_SOFTWARE_INTERVAL_SECONDS."""
        interval = self.settings.sync_software_interval_seconds
        if interval <= 0:
            return True, None
        with conn.cursor() as cur:
            cur.execute(
                "SELECT last_sync_status, last_sync_at, rows_total FROM sync_state WHERE entity = 'software'"
            )
            row = cur.fetchone()
        if not row:
            return True, None
        status, last_sync_at, rows_total = row
        if status != "ok" or last_sync_at is None or not rows_total or int(rows_total) <= 0:
            return True, None
        age_s = max(0.0, (datetime.now(timezone.utc) - last_sync_at).total_seconds())
        return age_s >= interval, round(age_s, 1)

    def _sync_computers_and_children(
        self,
        conn: psycopg.Connection,
        client: GlpiClient,
        fallback_ts: datetime,
        ips_by_type: dict[str, dict[int, list[str]]] | None = None,
    ) -> tuple[int, datetime | None]:
        """Sync computer + net_iface + disk + software; returns (entities_ok_delta, max_watermark)."""
        sw_due, sw_age_s = self._should_sync_software(conn)
        for ent in ("computer", "net_iface", "disk"):
            self._update_sync_state(conn, entity=ent, status="running", resume_offset=0, error=None)
        if sw_due:
            self._update_sync_state(conn, entity="software", status="running", resume_offset=0, error=None)

        agents_map = self._fetch_agents_map(client)
        os_map = self._fetch_os_map(client)
        comp_ips_map = (ips_by_type or {}).get("computer") if ips_by_type is not None else self._fetch_ipaddresses_map(client).get("computer", {})
        offset = 0
        batch_size = self.settings.sync_batch_size
        sleep_s = self.settings.sync_batch_sleep
        seen_ids: list[int] = []
        asset_date_mod: dict[int, datetime] = {}
        asset_name_to_id: dict[str, int] = {}
        tot_assets = tot_ifaces = tot_disks = tot_sws = 0
        max_mod: datetime | None = None
        saw_embedded_disks = False
        saw_embedded_softwares = False

        while not self.stop_event.is_set():
            METRIC_BATCH_OFFSET.labels(entity="computer").set(offset)
            page, total = self._call_with_backoff(
                client.list_itemtype_page,
                "Computer",
                limit=batch_size,
                offset=offset,
                include_deleted=False,
                options={
                    "with_networkports": "true",
                    "with_disks": "true",
                    "with_softwares": "true",
                },
            )
            if not page:
                break

            page_has_disks = any(("disks" in it or "_disks" in it) for it in page)
            page_has_softwares = any(("softwares" in it or "_softwares" in it) for it in page)
            saw_embedded_disks = saw_embedded_disks or page_has_disks
            saw_embedded_softwares = saw_embedded_softwares or page_has_softwares

            a_cnt, i_cnt, d_cnt, s_cnt, batch_mod = self._upsert_computer_batch(
                conn,
                page,
                agents_map,
                fallback_ts,
                ips_map=comp_ips_map,
                os_map=os_map,
                sync_disks=page_has_disks,
                sync_softwares=page_has_softwares,
            )
            tot_assets += a_cnt
            tot_ifaces += i_cnt
            tot_disks += d_cnt
            tot_sws += s_cnt
            for item in page:
                cid = _clean_int(item.get("id"), min_val=1, max_val=2_000_000_000)
                if cid is not None:
                    seen_ids.append(cid)
                    asset_date_mod[cid] = _clean_ts(item.get("date_mod") or item.get("date_creation"), fallback_ts)
                    cname = _clean_text(item.get("name"))
                    if cname:
                        asset_name_to_id[cname] = cid
            if batch_mod is not None and (max_mod is None or batch_mod > max_mod):
                max_mod = batch_mod

            offset += len(page)
            self._update_sync_state(conn, entity="computer", status="running", resume_offset=offset)
            _log(
                "computer_batch_synced",
                offset=offset,
                total=total,
                batch_assets=a_cnt,
                batch_ifaces=i_cnt,
                batch_disks=d_cnt,
                batch_software=s_cnt,
                embedded_disks=page_has_disks,
                embedded_softwares=page_has_softwares,
            )

            if not _has_more_pages(len(page), offset, total, batch_size):
                break
            if sleep_s > 0 and self._sleep(sleep_s):
                raise InterruptedError("Stop requested between computer batches")

        # GHOST soft-delete for assets no longer active in GLPI
        if seen_ids:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE asset SET is_deleted = true, synced_at = now() WHERE NOT is_deleted AND NOT (glpi_id = ANY(%s))",
                    (seen_ids,),
                )
            conn.commit()

        # Real GLPI 12 relational batch fallback when /Computer list omits disks/softwares
        valid_asset_ids = set(seen_ids)
        if valid_asset_ids and not saw_embedded_disks and not self.stop_event.is_set():
            tot_disks = self._sync_disks_relational(conn, client, valid_asset_ids, asset_name_to_id)
        sw_synced_this_round = saw_embedded_softwares
        if valid_asset_ids and not saw_embedded_softwares and not self.stop_event.is_set():
            if sw_due:
                tot_sws, sw_wm = self._sync_softwares_relational(
                    conn, client, valid_asset_ids, asset_date_mod, fallback_ts
                )
                sw_synced_this_round = True
                if sw_wm is not None and (max_mod is None or sw_wm > max_mod):
                    max_mod = sw_wm
            else:
                _log(
                    "software_relational_skipped_fresh",
                    age_seconds=sw_age_s,
                    interval_seconds=self.settings.sync_software_interval_seconds,
                )

        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM asset WHERE NOT is_deleted")
            db_assets = int(cur.fetchone()[0])
            cur.execute("SELECT COUNT(*) FROM net_iface")
            db_ifaces = int(cur.fetchone()[0])
            cur.execute("SELECT COUNT(*) FROM disk")
            db_disks = int(cur.fetchone()[0])
            cur.execute("SELECT COUNT(*) FROM software")
            db_sws = int(cur.fetchone()[0])

        self._update_sync_state(conn, entity="computer", status="ok", watermark=max_mod, rows_last_run=tot_assets, rows_total=db_assets, resume_offset=None)
        self._update_sync_state(conn, entity="net_iface", status="ok", watermark=max_mod, rows_last_run=tot_ifaces, rows_total=db_ifaces, resume_offset=None)
        self._update_sync_state(conn, entity="disk", status="ok", watermark=max_mod, rows_last_run=tot_disks, rows_total=db_disks, resume_offset=None)
        if sw_synced_this_round:
            self._update_sync_state(conn, entity="software", status="ok", watermark=max_mod, rows_last_run=tot_sws, rows_total=db_sws, resume_offset=None)
        return 4, max_mod

    def _fetch_netdevice_ports_map(self, client: GlpiClient) -> dict[int, tuple[int, str | None]]:
        """Bulk-fetch NetworkPort counts and primary MAC for NetworkEquipment without PHP with_networkports OOM."""
        result: dict[int, list[Any]] = {}  # nid -> [count, primary_mac]
        offset = 0
        batch_size = max(500, self.settings.sync_relational_batch_size)
        sleep_s = self.settings.sync_relational_sleep
        try:
            while not self.stop_event.is_set():
                page, total = self._call_with_backoff(
                    client.list_itemtype_page,
                    "NetworkPort",
                    limit=batch_size,
                    offset=offset,
                    include_deleted=False,
                    expand_dropdowns=False,
                )
                if not page:
                    break
                for row in page:
                    itype = str(row.get("itemtype") or "").strip().lower()
                    if itype != "networkequipment":
                        continue
                    nid = _clean_int(row.get("items_id"), min_val=1, max_val=2_000_000_000)
                    if nid is None:
                        continue
                    entry = result.setdefault(nid, [0, None])
                    entry[0] += 1
                    if entry[1] is None:
                        mac = _clean_mac(row.get("mac"))
                        if mac:
                            entry[1] = mac
                offset += len(page)
                if not _has_more_pages(len(page), offset, total, batch_size):
                    break
                if sleep_s > 0 and self._sleep(sleep_s):
                    raise InterruptedError("Stop requested while loading NetworkPort summary")
        except InterruptedError:
            raise
        except Exception as exc:
            _log("netdevice_ports_map_warn", error=str(exc))
            return {}
        out = {nid: (int(v[0]), v[1]) for nid, v in result.items()}
        if out:
            _log("netdevice_ports_loaded", devices=len(out), total_ports=sum(v[0] for v in out.values()))
        return out

    def _sync_net_devices(
        self,
        conn: psycopg.Connection,
        client: GlpiClient,
        fallback_ts: datetime,
        net_ips_map: dict[int, list[str]] | None = None,
    ) -> tuple[int, datetime | None]:
        self._update_sync_state(conn, entity="net_device", status="running", resume_offset=0, error=None)
        net_ports_map = self._fetch_netdevice_ports_map(client)
        offset = 0
        batch_size = self.settings.sync_batch_size
        sleep_s = self.settings.sync_batch_sleep
        tot_rows = 0
        seen_ids: list[int] = []
        max_mod: datetime | None = None
        expand_dd = True

        while not self.stop_event.is_set():
            METRIC_BATCH_OFFSET.labels(entity="net_device").set(offset)
            # Do NOT pass with_networkports=true on bulk NetworkEquipment pages:
            # 200 switches x 50-500 SNMP ports overflows GLPI PHP memory_limit (HTTP 500).
            # IPs come from /IPAddress fallback and port count/MAC from /NetworkPort.
            try:
                page, total = self._call_with_backoff(
                    client.list_itemtype_page,
                    "NetworkEquipment",
                    limit=batch_size,
                    offset=offset,
                    include_deleted=False,
                    expand_dropdowns=expand_dd,
                )
            except GlpiError as exc:
                if expand_dd and exc.http_status and exc.http_status >= 500:
                    _log("net_device_expand_fallback", offset=offset, detail=str(exc))
                    expand_dd = False
                    continue
                raise
            if not page:
                break

            now = datetime.now(timezone.utc)
            rows_to_upsert: list[tuple[Any, ...]] = []
            for item in page:
                nid = _clean_int(item.get("id"), min_val=1, max_val=2_000_000_000)
                if nid is None:
                    continue
                seen_ids.append(nid)
                nets = extract_network_rows(item)
                all_ips: list[str] = []
                for n in nets:
                    ip_c = _clean_ip(n.get("ip"))
                    if ip_c and ip_c not in all_ips:
                        all_ips.append(ip_c)
                for fb_ip in (net_ips_map or {}).get(nid, []):
                    if fb_ip not in all_ips:
                        all_ips.append(fb_ip)
                primary_ip = all_ips[0] if all_ips else None
                port_cnt_rel, primary_mac_rel = net_ports_map.get(nid, (0, None))
                primary_mac = (
                    next((_clean_mac(n.get("mac")) for n in nets if _clean_mac(n.get("mac"))), None)
                    or primary_mac_rel
                )
                date_mod = _clean_ts(item.get("date_mod") or item.get("date_creation"), fallback_ts)
                if max_mod is None or date_mod > max_mod:
                    max_mod = date_mod
                extra = {
                    "entity": _clean_dropdown(item.get("entity") or item.get("entities_id")) or "",
                    "asset_tag": _clean_text(item.get("otherserial")) or "",
                    "network_ports": len(nets) if nets else port_cnt_rel,
                    "all_ips": all_ips[:10],
                    "owner": (
                        _clean_dropdown(item.get("owner"))
                        or _clean_dropdown(item.get("users_id_tech"))
                        or _clean_dropdown(item.get("users_id"))
                        or _clean_dropdown(item.get("contact"))
                        or ""
                    ),
                    "owner_group": (
                        _clean_dropdown(item.get("owner_group"))
                        or _clean_dropdown(item.get("groups_id_tech"))
                        or _clean_dropdown(item.get("groups_id"))
                        or ""
                    ),
                }
                rows_to_upsert.append((
                    nid,
                    _clean_text(item.get("name")) or f"netdev-{nid}",
                    primary_ip,
                    primary_mac,
                    _clean_dropdown(item.get("device_type") or item.get("networkequipmenttypes_id")),
                    _clean_dropdown(item.get("manufacturer") or item.get("manufacturers_id")),
                    _clean_dropdown(item.get("model") or item.get("networkequipmentmodels_id")),
                    _clean_text(item.get("serial")),
                    _clean_dropdown(item.get("location") or item.get("locations_id")),
                    _clean_dropdown(item.get("status") or item.get("states_id")),
                    _clean_text(item.get("firmware")),
                    date_mod,
                    now,
                    json.dumps(extra, ensure_ascii=False),
                ))

            if rows_to_upsert:
                with conn.cursor() as cur:
                    cur.executemany(
                        """
                        INSERT INTO net_device (
                            glpi_id, name, ip, mac, device_type, manufacturer, model, serial,
                            location, status, firmware, glpi_date_mod, synced_at, extra
                        )
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                        ON CONFLICT (glpi_id) DO UPDATE SET
                            name = EXCLUDED.name,
                            ip = EXCLUDED.ip,
                            mac = EXCLUDED.mac,
                            device_type = EXCLUDED.device_type,
                            manufacturer = EXCLUDED.manufacturer,
                            model = EXCLUDED.model,
                            serial = EXCLUDED.serial,
                            location = EXCLUDED.location,
                            status = EXCLUDED.status,
                            firmware = EXCLUDED.firmware,
                            glpi_date_mod = EXCLUDED.glpi_date_mod,
                            synced_at = EXCLUDED.synced_at,
                            extra = EXCLUDED.extra
                        WHERE (
                            net_device.name, net_device.ip, net_device.mac, net_device.device_type,
                            net_device.manufacturer, net_device.model, net_device.serial, net_device.location,
                            net_device.status, net_device.firmware, net_device.glpi_date_mod, net_device.extra
                        ) IS DISTINCT FROM (
                            EXCLUDED.name, EXCLUDED.ip, EXCLUDED.mac, EXCLUDED.device_type,
                            EXCLUDED.manufacturer, EXCLUDED.model, EXCLUDED.serial, EXCLUDED.location,
                            EXCLUDED.status, EXCLUDED.firmware, EXCLUDED.glpi_date_mod, EXCLUDED.extra
                        )
                        """,
                        rows_to_upsert,
                    )
                conn.commit()
                tot_rows += len(rows_to_upsert)

            offset += len(page)
            self._update_sync_state(conn, entity="net_device", status="running", resume_offset=offset)
            if not _has_more_pages(len(page), offset, total, batch_size):
                break
            if sleep_s > 0 and self._sleep(sleep_s):
                raise InterruptedError("Stop requested between net_device batches")

        if seen_ids:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM net_device WHERE NOT (glpi_id = ANY(%s))", (seen_ids,))
            conn.commit()

        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM net_device")
            db_total = int(cur.fetchone()[0])

        self._update_sync_state(conn, entity="net_device", status="ok", watermark=max_mod, rows_last_run=tot_rows, rows_total=db_total, resume_offset=None)
        _log("net_devices_synced", rows=tot_rows, db_total=db_total)
        return 1, max_mod

    def _cleanup_expired_reports(self, conn: psycopg.Connection) -> None:
        cleanup_expired_reports(self.settings.reports_dir)
        try:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM report_job WHERE expires_at < now()")
            conn.commit()
        except Exception as exc:
            conn.rollback()
            _log("report_job_cleanup_warn", error=str(exc))

    def run_once(self) -> bool:
        started_at = datetime.now(timezone.utc)
        METRIC_LAST_ATTEMPT.set(started_at.timestamp())
        fallback_ts = started_at - timedelta(seconds=5)

        try:
            conn = psycopg.connect(self.dsn, connect_timeout=10)
        except Exception as exc:
            _log("db_connect_failed", error=str(exc))
            return False

        lock_acquired = False
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_try_advisory_lock(hashtext('glpi_sync'))")
                lock_acquired = bool(cur.fetchone()[0])
            conn.commit()

            if not lock_acquired:
                METRIC_LOCK_HELD.set(0)
                _log("lock_busy", message="Another sync-worker holds pg_advisory_lock('glpi_sync'); skipping round")
                return False

            METRIC_LOCK_HELD.set(1)
            self._cleanup_expired_reports(conn)

            entities_ok = 0
            entities_total = 5
            max_watermark: datetime | None = None
            aborted = False

            try:
                with GlpiClient(self.settings) as client:
                    ips_by_type = self._fetch_ipaddresses_map(client)
                    try:
                        ok_cnt, comp_wm = self._sync_computers_and_children(
                            conn, client, fallback_ts, ips_by_type=ips_by_type
                        )
                        entities_ok += ok_cnt
                        if comp_wm is not None and (max_watermark is None or comp_wm > max_watermark):
                            max_watermark = comp_wm
                    except RateLimitAbortedError as exc:
                        aborted = True
                        for ent in ("computer", "net_iface", "disk", "software"):
                            self._update_sync_state(conn, entity=ent, status="aborted", error=str(exc))
                        _log("sync_aborted_429", scope="computer", error=str(exc))
                    except InterruptedError:
                        _log("sync_interrupted", scope="computer")
                        return False
                    except Exception as exc:
                        for ent in ("computer", "net_iface", "disk", "software"):
                            self._update_sync_state(conn, entity=ent, status="failed", error=str(exc)[:500])
                        _log("sync_entity_failed", scope="computer", error=str(exc))

                    if not aborted and not self.stop_event.is_set():
                        try:
                            ok_cnt, net_wm = self._sync_net_devices(
                                conn, client, fallback_ts, net_ips_map=ips_by_type.get("networkequipment")
                            )
                            entities_ok += ok_cnt
                            if net_wm is not None and (max_watermark is None or net_wm > max_watermark):
                                max_watermark = net_wm
                        except RateLimitAbortedError as exc:
                            aborted = True
                            self._update_sync_state(conn, entity="net_device", status="aborted", error=str(exc))
                            _log("sync_aborted_429", scope="net_device", error=str(exc))
                        except InterruptedError:
                            _log("sync_interrupted", scope="net_device")
                            return False
                        except Exception as exc:
                            self._update_sync_state(conn, entity="net_device", status="failed", error=str(exc)[:500])
                            _log("sync_entity_failed", scope="net_device", error=str(exc))
            except GlpiError as exc:
                _log("glpi_session_failed", code=exc.code, http_status=exc.http_status, error=str(exc)[:500])
                for ent in ("computer", "net_iface", "disk", "software", "net_device"):
                    self._update_sync_state(conn, entity=ent, status="failed", error=str(exc)[:500])
                return False
            except Exception as exc:
                _log("glpi_session_error", error=str(exc)[:500])
                return False

            completed_at = datetime.now(timezone.utc)
            duration_ms = max(1, int((completed_at - started_at).total_seconds() * 1000))
            METRIC_ENTITIES_OK.set(entities_ok)
            METRIC_ENTITIES_TOTAL.set(entities_total)

            # Contract: NEVER write sync_epoch if entities_ok == 0 or round was aborted by 429
            if aborted or entities_ok < 1:
                _log(
                    "sync_round_no_epoch_update",
                    entities_ok=entities_ok,
                    entities_total=entities_total,
                    aborted=aborted,
                    duration_ms=duration_ms,
                )
                return False

            # Strict chk_watermark_strictly_past: source_watermark < last_completed_at
            watermark = max_watermark if max_watermark is not None else (completed_at - timedelta(seconds=1))
            if watermark >= completed_at:
                watermark = completed_at - timedelta(seconds=1)

            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO sync_epoch (
                        id, last_started_at, last_completed_at, source_watermark,
                        entities_ok, entities_total, is_full_refresh, duration_ms
                    )
                    VALUES (true, %s, %s, %s, %s, %s, true, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        last_started_at = EXCLUDED.last_started_at,
                        last_completed_at = EXCLUDED.last_completed_at,
                        source_watermark = EXCLUDED.source_watermark,
                        entities_ok = EXCLUDED.entities_ok,
                        entities_total = EXCLUDED.entities_total,
                        is_full_refresh = EXCLUDED.is_full_refresh,
                        duration_ms = EXCLUDED.duration_ms
                    """,
                    (started_at, completed_at, watermark, entities_ok, entities_total, duration_ms),
                )
            conn.commit()

            self._last_completed_ts = completed_at.timestamp()
            METRIC_LAST_COMPLETED.set(self._last_completed_ts)
            if entities_ok == entities_total:
                METRIC_LAST_SUCCESS.set(self._last_completed_ts)
            METRIC_LAG.set(0)
            _log(
                "sync_round_completed",
                entities_ok=entities_ok,
                entities_total=entities_total,
                watermark=watermark.isoformat(),
                duration_ms=duration_ms,
            )
            return entities_ok == entities_total
        finally:
            if lock_acquired:
                try:
                    with conn.cursor() as cur:
                        cur.execute("SELECT pg_advisory_unlock(hashtext('glpi_sync'))")
                    conn.commit()
                except Exception:
                    pass
                METRIC_LOCK_HELD.set(0)
            try:
                conn.close()
            except Exception:
                pass

    def _start_lag_ticker(self) -> threading.Thread:
        def _tick() -> None:
            while not self.stop_event.wait(timeout=15):
                if self._last_completed_ts is not None:
                    METRIC_LAG.set(max(0.0, time.time() - self._last_completed_ts))

        t = threading.Thread(target=_tick, name="sync-lag-ticker", daemon=True)
        t.start()
        return t

    def run_forever(self) -> None:
        start_http_server(self.settings.sync_metrics_port, addr="0.0.0.0")
        _log(
            "sync_worker_started",
            metrics_port=self.settings.sync_metrics_port,
            interval_seconds=self.settings.sync_interval_seconds,
            batch_size=self.settings.sync_batch_size,
            batch_sleep=self.settings.sync_batch_sleep,
        )
        self._start_lag_ticker()

        while not self.stop_event.is_set():
            ok = self.run_once()
            wait_s = self.settings.sync_interval_seconds if ok else min(60, self.settings.sync_interval_seconds)
            if self._sleep(wait_s):
                break
        _log("sync_worker_stopped")


def main() -> int:
    parser = argparse.ArgumentParser(description="GLPI 12 -> PostgreSQL asset_cache sync worker")
    parser.add_argument("--once", action="store_true", help="Run one sync round and exit")
    args = parser.parse_args()

    settings = Settings.from_env()
    stop_event = threading.Event()

    def _handle_signal(signum, _frame):
        _log("signal_received", signum=signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    worker = GlpiSyncWorker(settings, stop_event=stop_event)
    if args.once:
        return 0 if worker.run_once() else 1
    worker.run_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
