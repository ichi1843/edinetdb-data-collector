"""
backfill_trigger.py
backfill_check.py の結果に基づいて GitHub Actions を自動トリガー。

必要な環境変数:
  GITHUB_TOKEN : PAT（Actions: write 権限）
  GITHUB_OWNER : ichi1843
  GITHUB_REPO  : edinetdb-data-collector
"""

import os
import sys
import json
import time
import logging
import requests

sys.path.insert(0, ".")
from common import setup_logging, now_jst

log = logging.getLogger(__name__)

GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")
GITHUB_OWNER = os.environ.get("GITHUB_OWNER", "ichi1843")
GITHUB_REPO  = os.environ.get("GITHUB_REPO",  "edinetdb-data-collector")
DISPATCH_INTERVAL = 2  # sec

RATIOS_SPLITS      = 8
EARNINGS_SPLITS    = 4
TEXT_BLOCKS_SPLITS = 8


def dispatch(workflow_id: str, inputs: dict) -> bool:
    url = (f"https://api.github.com/repos/{GITHUB_OWNER}/{GITHUB_REPO}"
           f"/actions/workflows/{workflow_id}/dispatches")
    resp = requests.post(url, headers={
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }, json={"ref": "main", "inputs": inputs}, timeout=30)

    ok = resp.status_code == 204
    icon = "✅" if ok else "❌"
    log.info(f"  {icon} {workflow_id} {inputs} → {resp.status_code}")
    return ok


def main():
    setup_logging()
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    if not GITHUB_TOKEN:
        print("❌ GITHUB_TOKEN 未設定")
        raise SystemExit(1)

    with open("/tmp/backfill_check_result.json") as f:
        check = json.load(f)

    missing = check.get("all_missing", {})
    if not missing:
        print("✅ 不足なし"); return

    print(f"\nバックフィル対象: {list(missing.keys())}")
    if args.dry_run:
        print("DRY RUN: API呼び出しなし"); return

    total = 0

    # 月次バルク（ratios / analysis / industries / industries_detail）
    bulk_months = set()
    for k in ["ratios", "analysis", "industries", "industries_detail"]:
        if k in missing:
            bulk_months.update(missing[k])
    for month in sorted(bulk_months):
        for split in range(RATIOS_SPLITS):
            dispatch("monthly_bulk.yml", {
                "split_index":    str(split),
                "target_month":   month,
                "run_industries": "true" if split == 0 else "false",
            })
            total += 1
            time.sleep(DISPATCH_INTERVAL)

    # rankings
    for month in sorted(missing.get("rankings", [])):
        dispatch("monthly_rankings.yml", {"target_month": month})
        total += 1
        time.sleep(DISPATCH_INTERVAL)

    # earnings（直近30日制約あり・過去分は復元不可）
    for month in sorted(missing.get("earnings", [])):
        for split in range(EARNINGS_SPLITS):
            dispatch("weekly_earnings.yml", {
                "split_index":  str(split),
                "target_month": month,
            })
            total += 1
            time.sleep(DISPATCH_INTERVAL)

    # text_blocks（年次）
    for year in sorted(missing.get("text_blocks", [])):
        for split in range(TEXT_BLOCKS_SPLITS):
            dispatch("annual_text_blocks.yml", {
                "split_index": str(split),
                "fiscal_year": year,
            })
            total += 1
            time.sleep(DISPATCH_INTERVAL)

    print(f"\n✅ {total}ワークフローをトリガーしました")
    print(f"進捗: https://github.com/{GITHUB_OWNER}/{GITHUB_REPO}/actions")
    print("完了後: python pull_to_local.py")


if __name__ == "__main__":
    main()
