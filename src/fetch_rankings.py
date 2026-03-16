"""
fetch_rankings.py
全18指標のランキングを取得して1ファイルにまとめてR2に保存。

取得元: GET /v1/rankings/{metric} × 18指標
保存先: s3://edinet/rankings/{YYYYMM}/rankings_{YYYYMM}.parquet

- 18 req で全銘柄横断ランキングを取得（コスパ最強）
- 月次スナップショット形式で蓄積
- 全指標を1つのParquetに統合（metric カラムで区別）
"""

import sys
import logging

import pandas as pd
import requests

sys.path.insert(0, ".")
from common import (
    setup_logging, get_r2_client, save_parquet, save_json,
    api_get, now_jst, this_month,
)

log = logging.getLogger(__name__)

# 新リファレンス（2026年3月版）準拠の全18指標
# 旧リファレンスにあった free-cf・oi-growth は廃止済みのため除外
ALL_METRICS = [
    "roe",
    "operating-margin",
    "net-margin",
    "roa",
    "equity-ratio",
    "per",
    "eps",
    "dividend-yield",
    "payout-ratio",
    "free-cf",
    "revenue",
    "health-score",
    "revenue-growth",
    "ni-growth",
    "eps-growth",
    "revenue-cagr-3y",
    "oi-cagr-3y",
    "ni-cagr-3y",
    "eps-cagr-3y",
]

RANKING_LIMIT = 500  # 最大500件（全上場銘柄をカバー）


def fetch_all_rankings(session: requests.Session) -> pd.DataFrame:
    all_rows = []
    for metric in ALL_METRICS:
        log.info(f"Fetching ranking: {metric}")
        data = api_get(f"/v1/rankings/{metric}", session, params={"limit": RANKING_LIMIT})
        if not data:
            log.warning(f"No data: {metric}")
            continue
        for row in data:
            row["metric"] = metric
            all_rows.append(row)
        log.info(f"  → {len(data)} entries")

    df = pd.DataFrame(all_rows)
    log.info(f"Total: {len(df)} rows ({len(ALL_METRICS)} metrics)")
    return df


def main():
    setup_logging()
    start        = now_jst()
    target_month = this_month()
    log.info(f"=== fetch_rankings start: {start.isoformat()} month={target_month} ===")

    s3      = get_r2_client()
    session = requests.Session()

    try:
        df = fetch_all_rankings(session)
        if df.empty:
            raise RuntimeError("No ranking data")

        df["snapshot_month"] = target_month
        df["fetched_at"]     = start.isoformat()

        save_parquet(df, s3, f"rankings/{target_month}/rankings_{target_month}.parquet")
        save_json({"last_run": start.isoformat(), "status": "success",
                   "metrics": ALL_METRICS, "total_rows": len(df)},
                  s3, f"meta/rankings_{target_month}_status.json")

        log.info(f"=== fetch_rankings completed: {len(df)} rows ===")

    except Exception as e:
        log.error(f"Error: {e}", exc_info=True)
        save_json({"last_run": start.isoformat(), "status": "error", "error": str(e)},
                  s3, f"meta/rankings_{target_month}_status.json")
        raise


if __name__ == "__main__":
    main()
