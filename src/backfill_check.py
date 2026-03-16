"""
backfill_check.py
ローカルParquetに何月・何年分があるかを確認し不足を検出する。

チェック対象:
  月次データ: rankings / ratios / analysis / industries / industries_detail / earnings
  年次データ: text_blocks
"""

import os
import sys
import json
import logging
import argparse
import subprocess
from pathlib import Path

sys.path.insert(0, ".")
from common import setup_logging, now_jst, this_month

log = logging.getLogger(__name__)

LOCAL_DATA_DIR = Path(os.environ.get(
    "EDINET_LOCAL_DIR",
    os.path.expanduser("~/.Company_stock_investment/data/edinet")
))

# 月次チェック対象（直近12ヶ月）
MONTHLY_TARGETS = [
    "dim_companies",
    "fact_financials",
    "rankings", "ratios", "analysis",
    "industries", "industries_detail", "earnings",
]

# 年次チェック対象（直近5年）
ANNUAL_TARGETS = ["text_blocks"]

TARGET_MONTHS = 12
TARGET_YEARS  = 5


def get_expected_months(n: int) -> list[str]:
    months = []
    now = now_jst()
    for i in range(n):
        y = now.year
        m = now.month - i
        while m <= 0:
            m += 12; y -= 1
        months.append(f"{y}{m:02d}")
    return sorted(months)


def get_expected_years(n: int) -> list[str]:
    now = now_jst()
    return [str(now.year - 1 - i) for i in range(n)]


def get_local_months(subdir: str) -> set[str]:
    d = LOCAL_DATA_DIR / subdir
    if not d.exists():
        return set()
    months = set()
    for f in d.glob("*.parquet"):
        # ファイル名から YYYYMM を抽出
        for part in f.stem.split("_"):
            if len(part) == 6 and part.isdigit():
                months.add(part)
    return months


def get_local_years(subdir: str) -> set[str]:
    d = LOCAL_DATA_DIR / subdir
    if not d.exists():
        return set()
    years = set()
    for f in d.glob("*.parquet"):
        for part in f.stem.split("_"):
            if len(part) == 4 and part.isdigit() and 2000 <= int(part) <= 2100:
                years.add(part)
    return years


def main():
    setup_logging()
    parser = argparse.ArgumentParser()
    parser.add_argument("--trigger", action="store_true")
    parser.add_argument("--months", type=int, default=TARGET_MONTHS)
    parser.add_argument("--years",  type=int, default=TARGET_YEARS)
    args = parser.parse_args()

    expected_months = get_expected_months(args.months)
    expected_years  = get_expected_years(args.years)

    print(f"\n{'='*65}")
    print(f"EDINET ローカルデータ 不足チェック")
    print(f"月次: 直近{args.months}ヶ月 ({expected_months[0]}〜{expected_months[-1]})")
    print(f"年次: 直近{args.years}年 ({expected_years[-1]}〜{expected_years[0]})")
    print(f"{'='*65}")

    all_missing = {}

    # 月次チェック
    print("\n【月次データ】")
    for name in MONTHLY_TARGETS:
        local   = get_local_months(name)
        missing = sorted(set(expected_months) - local)
        span    = f"{min(local)}〜{max(local)} ({len(local)}ヶ月)" if local else "なし"
        status  = "✅" if not missing else "❌"
        miss_str = ", ".join(missing) if missing else "なし"
        print(f"  {status} [{name:20s}] 保持: {span:35s} 不足: {miss_str}")
        if missing:
            all_missing[name] = missing

    # 年次チェック
    print("\n【年次データ】")
    for name in ANNUAL_TARGETS:
        local   = get_local_years(name)
        missing = sorted(set(expected_years) - local)
        span    = f"{min(local)}〜{max(local)} ({len(local)}年)" if local else "なし"
        status  = "✅" if not missing else "❌"
        miss_str = ", ".join(missing) if missing else "なし"
        print(f"  {status} [{name:20s}] 保持: {span:35s} 不足: {miss_str}")
        if missing:
            all_missing[name] = missing

    print(f"\n{'='*65}")
    if not all_missing:
        print("✅ 全データ揃っています")
    else:
        print(f"❌ 不足あり: {list(all_missing.keys())}")
        if args.trigger:
            print("→ backfill_trigger.py を起動します...")
            subprocess.run([sys.executable, "backfill_trigger.py"], check=False)
        else:
            print("→ 補完: python backfill_check.py --trigger")
    print(f"{'='*65}\n")

    # JSON保存（他スクリプト連携用）
    result = {
        "checked_at": now_jst().isoformat(),
        "all_missing": all_missing,
        "needs_backfill": bool(all_missing),
    }
    with open("/tmp/backfill_check_result.json", "w") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)

    return all_missing


if __name__ == "__main__":
    main()
