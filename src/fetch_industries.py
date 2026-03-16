"""
fetch_industries.py
全33業種の一覧と平均指標を取得してR2に保存。

取得元: GET /v1/industries  （1 req で完了）
保存先: s3://edinet/industries/industries_{YYYYMM}.parquet

- 月次実行・1ファイルで管理
- 業種別相対評価（個別銘柄 vs 業種平均）に使用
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


def main():
    setup_logging()
    start        = now_jst()
    target_month = this_month()
    log.info(f"=== fetch_industries start: {start.isoformat()} ===")

    s3      = get_r2_client()
    session = requests.Session()

    try:
        data = api_get("/v1/industries", session)
        if not data:
            raise RuntimeError("No industries data returned")

        df = pd.DataFrame(data)
        df["snapshot_month"] = target_month
        df["fetched_at"]     = start.isoformat()

        log.info(f"Fetched {len(df)} industries")

        save_parquet(df, s3, f"industries/industries_{target_month}.parquet")
        save_json({"last_run": start.isoformat(), "status": "success",
                   "total_industries": len(df)},
                  s3, f"meta/industries_{target_month}_status.json")

        log.info("=== fetch_industries completed ===")

    except Exception as e:
        log.error(f"Error: {e}", exc_info=True)
        save_json({"last_run": start.isoformat(), "status": "error", "error": str(e)},
                  s3, f"meta/industries_{target_month}_status.json")
        raise


if __name__ == "__main__":
    main()
