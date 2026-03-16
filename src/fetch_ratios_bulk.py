"""
fetch_ratios_bulk.py
全銘柄の財務指標（ratios）を取得してR2に保存。

取得元: GET /v1/companies/{edinet_code}/ratios
保存先: s3://edinet/ratios/{YYYYMM}/ratios_{YYYYMM}.parquet

- Pro プラン 1,000req/日 を考慮し 4日分割で実行
- SPLIT_INDEX=0～3 を GitHub Actions matrix strategy で制御
- 中断・再実行に対応（partial ファイルで進捗保存）
- 全 split 完了後に自動マージして最終ファイルを生成
"""

import os
import sys
import logging
import argparse

import pandas as pd
import requests

sys.path.insert(0, ".")
from common import (
    setup_logging, get_r2_client, save_parquet, load_parquet, save_json,
    api_get, load_companies_master, get_all_edinet_codes, now_jst, this_month,
)

log = logging.getLogger(__name__)

TOTAL_SPLITS  = 8   # Pro 1,000req/日制限対応。analysis と同日並列実行しても合計1,000以下
SAVE_INTERVAL = 100


def get_split_codes(all_codes: list[str], split_index: int) -> list[str]:
    chunk = len(all_codes) // TOTAL_SPLITS + 1
    start = split_index * chunk
    codes = all_codes[start: start + chunk]
    log.info(f"Split {split_index}/{TOTAL_SPLITS-1}: {len(codes)} codes")
    return codes


def try_merge_final(s3, target_month: str) -> bool:
    """全 split の partial が揃っていればマージして最終ファイルを生成"""
    dfs = []
    for i in range(TOTAL_SPLITS):
        df = load_parquet(s3, f"ratios/{target_month}/partial/split{i}.parquet")
        if df is None:
            log.info(f"Split {i} not ready, skipping merge")
            return False
        dfs.append(df)
    merged = pd.concat(dfs, ignore_index=True)
    save_parquet(merged, s3, f"ratios/{target_month}/ratios_{target_month}.parquet")
    log.info(f"Merged: {len(merged)} rows")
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
    log.info(f"=== fetch_ratios_bulk split={split_index} month={target_month} ===")

    s3      = get_r2_client()
    session = requests.Session()

    try:
        df_master = load_companies_master(s3)
        codes     = get_split_codes(get_all_edinet_codes(df_master), split_index)

        # 再開用: 既存 partial を読み込む
        df_existing = load_parquet(s3, f"ratios/{target_month}/partial/split{split_index}.parquet")
        done_codes  = set(df_existing["edinet_code"].unique()) if df_existing is not None else set()
        rows        = df_existing.to_dict("records") if df_existing is not None else []
        if done_codes:
            log.info(f"Resuming: {len(done_codes)} done")

        success = skip = 0
        for i, code in enumerate(codes):
            if code in done_codes:
                continue
            data = api_get(f"/v1/companies/{code}/ratios", session)
            if data and isinstance(data, list):
                for row in data:
                    row["edinet_code"]    = code
                    row["snapshot_month"] = target_month
                rows.extend(data)
                success += 1
            else:
                skip += 1

            if (i + 1) % SAVE_INTERVAL == 0:
                save_parquet(pd.DataFrame(rows), s3,
                             f"ratios/{target_month}/partial/split{split_index}.parquet")
                log.info(f"  {i+1}/{len(codes)}: ok={success} skip={skip}")

        # 最終保存
        if rows:
            save_parquet(pd.DataFrame(rows), s3,
                         f"ratios/{target_month}/partial/split{split_index}.parquet")
        log.info(f"Split {split_index} done: ok={success} skip={skip} rows={len(rows)}")

        try_merge_final(s3, target_month)

        save_json({"last_run": start.isoformat(), "status": "success",
                   "split_index": split_index, "success": success, "skip": skip},
                  s3, f"meta/ratios_{target_month}_split{split_index}.json")

    except Exception as e:
        log.error(f"Error: {e}", exc_info=True)
        save_json({"last_run": start.isoformat(), "status": "error", "error": str(e)},
                  s3, f"meta/ratios_{target_month}_split{split_index}.json")
        raise


if __name__ == "__main__":
    main()
