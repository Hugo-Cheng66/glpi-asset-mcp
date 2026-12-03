#!/usr/bin/env python3
"""
Strictly read-only, zero-leak GLPI 12 REST API compatibility probe for sync-worker.

Safety guarantees:
  - Uses ONLY HTTP GET (/status, /initSession, /<Itemtype>?range=..., /killSession).
  - NEVER prints tokens, hostnames, IP addresses, serials, emails, or software names.
  - Prints ONLY HTTP status codes, Content-Range totals, JSON key names, and field types.
  - Safe to paste the full stdout back for sync-worker compatibility verification.

Usage:
  export GLPI_BASE_URL="https://glpi.corp.local/apirest.php"
  export GLPI_APP_TOKEN="..."
  export GLPI_USER_TOKEN="..."
  python3 probe_glpi12_api.py --ca /path/to/corp-ca.crt
  # Or omit env vars to enter tokens interactively (hidden input, not saved to shell history).
"""
from __future__ import annotations

import argparse
import getpass
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


def _build_ssl_context(ca_bundle: str | None, insecure: bool) -> ssl.SSLContext:
    if insecure:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx
    if ca_bundle:
        return ssl.create_default_context(cafile=ca_bundle)
    return ssl.create_default_context()


def _http_get(
    url: str,
    headers: dict[str, str],
    ssl_ctx: ssl.SSLContext,
    timeout: int = 30,
) -> tuple[int, dict[str, str], Any, str | None, float]:
    t0 = time.monotonic()
    req = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ssl_ctx) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
            hdrs = {k.lower(): v for k, v in resp.headers.items()}
            try:
                data = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                data = None
            return resp.status, hdrs, data, None, elapsed_ms
    except urllib.error.HTTPError as exc:
        elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
        hdrs = {k.lower(): v for k, v in (exc.headers.items() if exc.headers else [])}
        # Only capture GLPI error code tag (first array element), never payload details
        err_tag = f"HTTP_{exc.code}"
        try:
            body = exc.read().decode("utf-8", errors="replace")
            parsed = json.loads(body)
            if isinstance(parsed, list) and parsed and isinstance(parsed[0], str):
                err_tag = parsed[0][:80]
        except Exception:
            pass
        return exc.code, hdrs, None, err_tag, elapsed_ms
    except Exception as exc:
        elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
        return 0, {}, None, type(exc).__name__, elapsed_ms


def _type_map(obj: Any, fields: list[str]) -> dict[str, str]:
    if not isinstance(obj, dict):
        return {}
    out: dict[str, str] = {}
    for f in fields:
        if f in obj:
            val = obj[f]
            if isinstance(val, list):
                out[f] = f"list(len={len(val)})"
            elif isinstance(val, dict):
                out[f] = f"dict(keys={len(val)})"
            elif val is None:
                out[f] = "null"
            else:
                out[f] = type(val).__name__
        else:
            out[f] = "MISSING"
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only zero-leak GLPI 12 REST API probe")
    parser.add_argument("--url", default=os.environ.get("GLPI_BASE_URL", ""), help="GLPI base URL or /apirest.php URL")
    parser.add_argument("--ca", default=os.environ.get("GLPI_CA_BUNDLE", ""), help="Path to internal CA bundle PEM")
    parser.add_argument("--insecure", action="store_true", help="Disable TLS certificate verification (testing only)")
    parser.add_argument("--timeout", type=int, default=30, help="HTTP timeout in seconds (default: 30)")
    args = parser.parse_args()

    base_url = args.url.strip().rstrip("/")
    if not base_url:
        base_url = input("GLPI base URL (e.g. https://glpi.local/apirest.php): ").strip().rstrip("/")
    if not base_url.endswith("/apirest.php"):
        base_url = base_url + "/apirest.php"

    app_token = os.environ.get("GLPI_APP_TOKEN", "").strip()
    if not app_token:
        app_token = getpass.getpass("GLPI App-Token (leave blank if disabled): ").strip()

    user_token = os.environ.get("GLPI_USER_TOKEN", "").strip()
    if not user_token:
        user_token = getpass.getpass("GLPI User-Token: ").strip()

    ssl_ctx = _build_ssl_context(args.ca.strip() or None, args.insecure)
    base_headers: dict[str, str] = {"Accept": "application/json"}
    if app_token:
        base_headers["App-Token"] = app_token

    report: dict[str, Any] = {"endpoints": {}}

    # 1. /status
    st, hdrs, data, err, ms = _http_get(f"{base_url}/status", base_headers, ssl_ctx, args.timeout)
    report["status_endpoint"] = {"http": st, "ms": ms, "err": err, "keys": sorted(data.keys()) if isinstance(data, dict) else None}

    # 2. /initSession
    init_hdrs = dict(base_headers)
    init_hdrs["Authorization"] = f"user_token {user_token}"
    st, hdrs, data, err, ms = _http_get(f"{base_url}/initSession", init_hdrs, ssl_ctx, args.timeout)
    session_token = data.get("session_token") if isinstance(data, dict) else None
    report["init_session"] = {"http": st, "ms": ms, "err": err, "got_token": bool(session_token)}
    if not session_token:
        print(json.dumps(report, indent=2, sort_keys=True))
        return 1

    sess_headers = dict(base_headers)
    sess_headers["Session-Token"] = str(session_token)
    first_comp_id: int | None = None

    probes = [
        (
            "Computer_list",
            "/Computer",
            {"range": "0-1", "is_deleted": "0", "expand_dropdowns": "true", "with_networkports": "true", "with_disks": "true", "with_softwares": "true"},
            ["id", "name", "serial", "uuid", "operatingsystems_id", "locations_id", "states_id", "users_id_tech", "users_id", "groups_id_tech", "contact", "date_mod", "_networkports", "disks", "_disks", "softwares", "_softwares"],
        ),
        (
            "Agent_list",
            "/Agent",
            {"range": "0-1", "is_deleted": "0", "expand_dropdowns": "true"},
            ["id", "itemtype", "items_id", "version", "last_contact", "tag"],
        ),
        (
            "IPAddress_list_raw",
            "/IPAddress",
            {"range": "0-1", "is_deleted": "0", "expand_dropdowns": "false"},
            ["id", "mainitemtype", "mainitems_id", "itemtype", "items_id", "name", "is_deleted"],
        ),
        (
            "Item_Disk_list",
            "/Item_Disk",
            {"range": "0-1", "is_deleted": "0", "expand_dropdowns": "true"},
            ["id", "itemtype", "items_id", "name", "device", "mountpoint", "totalsize", "freesize", "filesystems_id"],
        ),
        (
            "Software_list",
            "/Software",
            {"range": "0-1", "is_deleted": "0", "expand_dropdowns": "true"},
            ["id", "name", "manufacturers_id", "date_mod"],
        ),
        (
            "SoftwareVersion_list_raw",
            "/SoftwareVersion",
            {"range": "0-1", "is_deleted": "0", "expand_dropdowns": "false"},
            ["id", "softwares_id", "name", "date_mod"],
        ),
        (
            "Item_SoftwareVersion_list_raw",
            "/Item_SoftwareVersion",
            {"range": "0-1", "is_deleted": "0", "expand_dropdowns": "false"},
            ["id", "itemtype", "items_id", "softwareversions_id", "date_install", "date_mod", "is_deleted"],
        ),
        (
            "Item_SoftwareVersion_pagecap_1000",
            "/Item_SoftwareVersion",
            {"range": "0-999", "is_deleted": "0", "expand_dropdowns": "false"},
            ["id", "itemtype", "items_id", "softwareversions_id"],
        ),
        (
            "NetworkEquipment_list",
            "/NetworkEquipment",
            {"range": "0-1", "is_deleted": "0", "expand_dropdowns": "true", "with_networkports": "true"},
            ["id", "name", "serial", "locations_id", "states_id", "manufacturers_id", "networkequipmentmodels_id", "networkequipmenttypes_id", "date_mod", "_networkports"],
        ),
    ]

    try:
        for label, path, params, check_fields in probes:
            qs = urllib.parse.urlencode(params)
            st, hdrs, data, err, ms = _http_get(f"{base_url}{path}?{qs}", sess_headers, ssl_ctx, args.timeout)
            items = data if isinstance(data, list) else (data.get("data") if isinstance(data, dict) and isinstance(data.get("data"), list) else [])
            sample = items[0] if items and isinstance(items[0], dict) else None
            if label == "Computer_list" and sample and isinstance(sample.get("id"), int):
                first_comp_id = int(sample["id"])
            report["endpoints"][label] = {
                "http": st,
                "ms": ms,
                "err": err,
                "content_range": hdrs.get("content-range"),
                "returned_rows": len(items),
                "sample_key_count": len(sample) if sample else 0,
                "field_types": _type_map(sample, check_fields),
            }

        # Single-item detail probe (never prints values, only key/length schema)
        if first_comp_id is not None:
            qs = urllib.parse.urlencode({
                "expand_dropdowns": "true",
                "with_networkports": "true",
                "with_disks": "true",
                "with_softwares": "true",
                "with_infocoms": "true",
            })
            st, hdrs, data, err, ms = _http_get(f"{base_url}/Computer/{first_comp_id}?{qs}", sess_headers, ssl_ctx, args.timeout)
            report["endpoints"]["Computer_single_detail"] = {
                "http": st,
                "ms": ms,
                "err": err,
                "sample_key_count": len(data) if isinstance(data, dict) else 0,
                "field_types": _type_map(
                    data,
                    ["_networkports", "disks", "_disks", "softwares", "_softwares", "_infocoms", "_devices"],
                ),
            }
    finally:
        _http_get(f"{base_url}/killSession", sess_headers, ssl_ctx, args.timeout)

    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
