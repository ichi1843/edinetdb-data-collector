"""
fetch_earnings_bulk.py
全銘柄の直近決算短信（earnings）を取得してR2に週次スナップショットとして蓄積。

取得元: GET /v1/companies/{edinet_code}/earnings
保存先: s3://edinet/earnings/{YYYYMM}/earnings_{YYYYMMDD}.parquet

【重要な制約】
APIは「直近30日以内」のデータしか返さない。
週次で実行することで欠損なく全件を蓄積する。
実行日付をファイル名に含めることで、週ごとのスナップショットとして過去分も保持。

保持例:
  earnings/202503/earnings_20260302.parquet  ← 3/2実行分
  earnings/202503/earnings_20260309.parquet  ← 3/9実行分（新規決算が追加）
  earnings/202503/earnings_20260316.parquet  ← 3/16実行分

DuckDB でまとめて読むときは:
  read_parquet('s3://edinet/earnings/202503/*.parquet')
  でその月の全スナップショットを統合できる。
"""

import os
import sys
import logging
import argparse
from datetime import datetime

import pandas as pd
import requests

sys.path.insert(0, ".")
from common import (
    setup_logging, get_r2_client, save_parquet, load_parquet, save_json,
    api_get, load_companies_master, get_all_edinet_codes, now_jst, this_month,
)

log = logging.getLogger(__name__)

TOTAL_SPLITS   = 4
SAVE_INTERVAL  = 100
EARNINGS_LIMIT = 8   # 1銘柄あたり取得件数（最大30）


def try_merge_splits(s3, run_date: str, target_month: str) -> bool:
    """全 split が揃ったら日次スナップショットファイルに統合"""
    dfs = []
    for i in range(TOTAL_SPLITS):
        df = load_parquet(s3, f"earnings/{target_month}/partial/{run_date}_split{i}.parquet")
        if df is None:
            log.info(f"Split {i} not ready, skipping merge")
            return False
        dfs.append(df)

    merged = pd.concat(dfs, ignore_index=True)
    # 実行日付をファイル名に含めて週次スナップショットとして保存
    save_parquet(merged, s3, f"earnings/{target_month}/earnings_{run_date}.parquet")
    log.info(f"Snapshot saved: earnings/{target_month}/earnings_{run_date}.parquet ({len(merged)} rows)")
    return True


def main():
    setup_logging()
    parser = argparse.ArgumentParser()
    parser.add_argument("--split-index", type=int,
                        default=int(os.environ.get("SPLIT_INDEX", 0)))
    parser.add_argument("--target-month", type=str, default=this_month())
    args = parser.parse_args()

    split_index  = args.split_index
    target_month = args.target_month
    start        = now_jst()
    run_date     = start.strftime("%Y%m%d")   # スナップショットの日付キー

    log.info(f"=== fetch_earnings_bulk split={split_index} date={run_date} ===")

    s3      = get_r2_client()
    session = requests.Session()

    try:
        df_master = load_companies_master(s3)
        all_codes = get_all_edinet_codes(df_master)
        chunk     = len(all_codes) // TOTAL_SPLITS + 1
        codes     = all_codes[split_index * chunk: (split_index + 1) * chunk]
        log.info(f"Split {split_index}: {len(codes)} codes")

        # 再開用: 同日の partial があれば続きから
        partial_key = f"earnings/{target_month}/partial/{run_date}_split{split_index}.parquet"
        df_existing = load_parquet(s3, partial_key)
        done_codes  = set(df_existing["edinet_code"].unique()) if df_existing is not None else set()
        rows        = df_existing.to_dict("records") if df_existing is not None else []
        if done_codes:
            log.info(f"Resuming: {len(done_codes)} codes already done")

        success = skip = 0
        for i, code in enumerate(codes):
            if code in done_codes:
                continue
            data = api_get(f"/v1/companies/{code}/earnings", session,
                           params={"limit": EARNINGS_LIMIT})
            if data and isinstance(data, list):
                for row in data:
                    row["edinet_code"]    = code
                    row["snapshot_date"]  = run_date       # 取得日
                    row["snapshot_month"] = target_month   # 月別集計用
                rows.extend(data)
                success += 1
            else:
                skip += 1

            if (i + 1) % SAVE_INTERVAL == 0:
                if rows:
                    save_parquet(pd.DataFrame(rows), s3, partial_key)
                log.info(f"  {i+1}/{len(codes)}: ok={success} skip={skip}")

        if rows:
            save_parquet(pd.DataFrame(rows), s3, partial_key)
        log.info(f"Split {split_index} done: ok={success} skip={skip} rows={len(rows)}")

        # 全split揃ったら日次スナップショットに統合
        try_merge_splits(s3, run_date, target_month)

        save_json({
            "last_run": start.isoformat(), "status": "success",
            "split_index": split_index, "run_date": run_date,
            "success": success, "skip": skip, "total_rows": len(rows),
        }, s3, f"meta/earnings_{run_date}_split{split_index}.json")

    except Exception as e:
        log.error(f"Error: {e}", exc_info=True)
        save_json({
            "last_run": start.isoformat(), "status": "error",
            "split_index": split_index, "run_date": run_date, "error": str(e),
        }, s3, f"meta/earnings_{run_date}_split{split_index}.json")
        raise


if __name__ == "__main__":
    main()
