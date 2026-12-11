import json
import unittest
from datetime import datetime, timedelta, timezone

from glpi_asset_mcp.config import Settings
from glpi_asset_mcp.glpi_client import parse_content_range, parse_retry_after
from glpi_asset_mcp.meta import (
    META_FIELDS,
    build_cache_state_and_meta,
    build_upstream_meta,
    enforce_response_budget,
    make_error_response,
)
from glpi_asset_mcp.server import McpServer


class V02ContractTests(unittest.TestCase):
    def test_meta_4_states(self) -> None:
        now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)

        # 1. initializing
        state, meta = build_cache_state_and_meta(None, now=now)
        self.assertEqual("initializing", state)
        self.assertTrue(meta["stale"])
        self.assertEqual("none", meta["source"])
        self.assertEqual({}, meta["entity_coverage"])
        for f in META_FIELDS:
            self.assertIn(f, meta)

        # 2. ok
        epoch_ok = {
            "last_completed_at": now - timedelta(seconds=120),
            "source_watermark": now - timedelta(seconds=180),
            "entities_ok": 5,
            "entities_total": 5,
        }
        state, meta = build_cache_state_and_meta(epoch_ok, stale_lag_seconds=3600, upstream_ok=True, now=now)
        self.assertEqual("ok", state)
        self.assertFalse(meta["stale"])
        self.assertEqual("cache", meta["source"])
        self.assertEqual(120, meta["lag_seconds"])
        self.assertIsNone(meta["warning"])

        # 3. partial (upstream unreachable -> stale=true)
        state, meta = build_cache_state_and_meta(
            epoch_ok, stale_lag_seconds=3600, upstream_ok=False, upstream_reason="connection refused", now=now
        )
        self.assertEqual("partial", state)
        self.assertTrue(meta["stale"])
        self.assertIn("unreachable", meta["warning"])

        # 4. partial (lag exceeded)
        epoch_old = {
            "last_completed_at": now - timedelta(seconds=5000),
            "source_watermark": now - timedelta(seconds=5200),
            "entities_ok": 5,
            "entities_total": 5,
        }
        state, meta = build_cache_state_and_meta(epoch_old, stale_lag_seconds=3600, upstream_ok=True, now=now)
        self.assertEqual("partial", state)
        self.assertTrue(meta["stale"])
        self.assertEqual(5000, meta["lag_seconds"])

    def test_upstream_meta_normal_and_degraded(self) -> None:
        m_ok = build_upstream_meta(ok=True)
        self.assertEqual("glpi", m_ok["source"])
        self.assertFalse(m_ok["stale"])
        self.assertEqual(0, m_ok["lag_seconds"])

        m_err = build_upstream_meta(ok=False)
        err_resp = make_error_response(code="upstream_unavailable", message="GLPI down", meta=m_err)
        self.assertFalse(err_resp["ok"])
        self.assertEqual("upstream_unavailable", err_resp["error"]["code"])
        self.assertEqual("glpi", err_resp["meta"]["source"])
        self.assertTrue(err_resp["meta"]["stale"])
        self.assertIsNone(err_resp["meta"]["lag_seconds"])
        self.assertTrue(bool(err_resp["meta"]["warning"]))

    def test_20kb_budget_enforced(self) -> None:
        big = {
            "ok": True,
            "state": "ok",
            "total_matches": 500,
            "returned": 500,
            "items": [{"id": i, "name": f"srv-{i:04d}", "blob": "x" * 200} for i in range(500)],
            "meta": build_upstream_meta(ok=True),
        }
        capped = enforce_response_budget(big, max_bytes=20480)
        size = len(json.dumps(capped, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        self.assertLessEqual(size, 20480)
        self.assertTrue(capped["truncated"])
        self.assertLess(capped["returned"], 500)

    def test_content_range_and_retry_after(self) -> None:
        self.assertEqual((0, 199, 1862), parse_content_range({"Content-Range": "0-199/1862"}))
        self.assertIsNone(parse_content_range({}))
        self.assertEqual(45.0, parse_retry_after("45"))
        self.assertIsNone(parse_retry_after(""))

    def test_glpi_raw_get_quarantined_by_default(self) -> None:
        srv = McpServer(Settings.from_env())
        self.assertNotIn("glpi_raw_get", srv.handlers)
        with self.assertRaises(PermissionError):
            srv.glpi_raw_get({"itemtype": "User", "id": 1})

    def test_sync_pagination_stop_rule_handles_server_page_cap(self) -> None:
        from glpi_asset_mcp.sync_worker import _clean_dropdown, _has_more_pages

        # Server caps page at 500 even though caller requested 2000, Content-Range total is 1200 -> keep paging!
        self.assertTrue(_has_more_pages(500, 500, 1200, 2000))
        self.assertFalse(_has_more_pages(200, 1200, 1200, 2000))
        self.assertFalse(_has_more_pages(0, 500, 1200, 2000))
        # No Content-Range total: fall back to page_len >= batch_size
        self.assertTrue(_has_more_pages(200, 200, None, 200))
        self.assertFalse(_has_more_pages(199, 199, None, 200))

        # GLPI 12 unset dropdown FKs return integer 0 -> must clean to None
        self.assertIsNone(_clean_dropdown(0))
        self.assertIsNone(_clean_dropdown("0"))
        self.assertIsNone(_clean_dropdown(""))
        self.assertIsNone(_clean_dropdown(None))
        self.assertEqual("SITE-01", _clean_dropdown("SITE-01"))

    def test_inventory_source_classification_plan_a(self) -> None:
        from glpi_asset_mcp.glpi_client import classify_inventory_source, parse_glpi_bool

        self.assertIs(parse_glpi_bool(1), True)
        self.assertIs(parse_glpi_bool("1"), True)
        self.assertIs(parse_glpi_bool(0), False)
        self.assertIs(parse_glpi_bool("0"), False)
        self.assertIsNone(parse_glpi_bool(None))
        self.assertIsNone(parse_glpi_bool("NULL"))

        # 1) Production local GLPI Agent (is_dynamic=1, GLPI Native Inventory, agent + version)
        self.assertEqual(
            "local_agent",
            classify_inventory_source(
                is_dynamic=True,
                update_source="GLPI Native Inventory",
                has_agent=True,
                agent_version="1.21",
                has_last_inventory=True,
            ),
        )
        # 2) Production vCenter/ESXi remote inventory (is_dynamic=1, agent linked, version NULL)
        self.assertEqual(
            "remote_inventory",
            classify_inventory_source(
                is_dynamic=True,
                update_source="GLPI Native Inventory",
                has_agent=True,
                agent_version=None,
                has_last_inventory=True,
            ),
        )
        # 3) Production Manual Maintenance (is_dynamic=0, no last_inv, no agent)
        self.assertEqual(
            "manual",
            classify_inventory_source(
                is_dynamic=False,
                update_source="Manual Maintenance",
                has_agent=False,
                agent_version=None,
                has_last_inventory=False,
            ),
        )
        # 4) Production manual without update_source (is_dynamic=0, update_source=None)
        self.assertEqual(
            "manual",
            classify_inventory_source(
                is_dynamic=False,
                update_source=None,
                has_agent=False,
                agent_version=None,
                has_last_inventory=False,
            ),
        )
        # 5) Production orphaned inventory (is_dynamic=1, has_last_inv=True, agent missing)
        self.assertEqual(
            "orphaned_inventory",
            classify_inventory_source(
                is_dynamic=True,
                update_source="GLPI Native Inventory",
                has_agent=False,
                agent_version=None,
                has_last_inventory=True,
            ),
        )
        # 6) Demo fallback when is_dynamic & update_source are absent
        self.assertEqual(
            "local_agent",
            classify_inventory_source(
                is_dynamic=None, update_source=None, has_agent=True, agent_version="1.20", has_last_inventory=True
            ),
        )
        self.assertEqual(
            "remote_inventory",
            classify_inventory_source(
                is_dynamic=None, update_source=None, has_agent=True, agent_version=None, has_last_inventory=True
            ),
        )
        self.assertEqual(
            "manual",
            classify_inventory_source(
                is_dynamic=None, update_source=None, has_agent=False, agent_version=None, has_last_inventory=False
            ),
        )
        self.assertEqual(
            "orphaned_inventory",
            classify_inventory_source(
                is_dynamic=None, update_source=None, has_agent=False, agent_version=None, has_last_inventory=True
            ),
        )

    def test_net_device_sync_avoids_with_networkports_and_enriches_from_networkport(self) -> None:
        from datetime import datetime, timezone
        from glpi_asset_mcp.sync_worker import GlpiSyncWorker

        calls: list[tuple[str, dict]] = []

        class FakeClient:
            def list_itemtype_page(self, itemtype, **kwargs):
                calls.append((itemtype, kwargs))
                if itemtype == "NetworkPort":
                    return (
                        [
                            {"itemtype": "NetworkEquipment", "items_id": 10, "mac": "aa:bb:cc:dd:ee:01"},
                            {"itemtype": "NetworkEquipment", "items_id": 10, "mac": "aa:bb:cc:dd:ee:02"},
                            {"itemtype": "Computer", "items_id": 10, "mac": "ff:ff:ff:ff:ff:ff"},
                        ],
                        3,
                    )
                if itemtype == "NetworkEquipment":
                    # Must never request with_networkports=true (causes GLPI PHP 500 on large switches)
                    assert not (kwargs.get("options") or {}).get("with_networkports")
                    return (
                        [
                            {
                                "id": 10,
                                "name": "core-sw-01",
                                "serial": "SN123",
                                "date_mod": "2026-12-11 08:00:00",
                            }
                        ],
                        1,
                    )
                return ([], 0)

        captured_rows: list[tuple] = []

        class FakeCursor:
            def __enter__(self):
                return self
            def __exit__(self, *args):
                return False
            def execute(self, sql, params=None):
                self._last_sql = sql
            def executemany(self, sql, rows):
                captured_rows.extend(rows)
            def fetchone(self):
                return (len(captured_rows),)

        class FakeConn:
            def cursor(self):
                return FakeCursor()
            def commit(self):
                pass
            def rollback(self):
                pass

        worker = GlpiSyncWorker.__new__(GlpiSyncWorker)
        import threading
        from pathlib import Path
        from glpi_asset_mcp.config import Settings
        worker.settings = Settings(
            glpi_base_url="http://glpi/apirest.php",
            glpi_app_token=None,
            glpi_user_token="t",
            glpi_username=None,
            glpi_password=None,
            reports_dir=Path("."),
            request_timeout_seconds=10,
            sync_batch_size=200,
            sync_batch_sleep=0,
        )
        worker.stop_event = threading.Event()
        worker._update_sync_state = lambda *a, **kw: None
        worker._call_with_backoff = lambda fn, *a, **kw: fn(*a, **kw)

        ok_cnt, _ = worker._sync_net_devices(
            FakeConn(),
            FakeClient(),
            datetime(2026, 12, 11, 8, 0, tzinfo=timezone.utc),
            net_ips_map={10: ["10.0.0.1"]},
        )
        self.assertEqual(ok_cnt, 1)
        self.assertEqual(len(captured_rows), 1)
        row = captured_rows[0]
        self.assertEqual(row[0], 10)
        self.assertEqual(row[1], "core-sw-01")
        self.assertEqual(row[2], "10.0.0.1")
        self.assertEqual(row[3], "aa:bb:cc:dd:ee:01")
        extra = json.loads(row[13])
        self.assertEqual(extra["network_ports"], 2)


if __name__ == "__main__":
    unittest.main()
