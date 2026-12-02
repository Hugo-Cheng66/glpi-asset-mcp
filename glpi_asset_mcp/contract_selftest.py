from __future__ import annotations

import argparse
import json
import sys

from .http_server import AssetToolService


def main() -> int:
    parser = argparse.ArgumentParser(description="Run GLPI Asset MCP meta-contract self-test")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Print JSON output")
    args = parser.parse_args()

    svc = AssetToolService()
    result = svc.run_meta_contract_selftest()
    if args.as_json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        for name, entry in result.get("tools", {}).items():
            meta = entry.get("meta") or {}
            print(f"{name:28s} ok={entry.get('ok')} state={entry.get('state')} source={meta.get('source')} stale={meta.get('stale')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
