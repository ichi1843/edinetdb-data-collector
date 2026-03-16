"""
fetch_analysis_bulk.py
全銘柄の財務健全性スコア・AI所見（analysis）を取得してR2に保存。

取得元: GET /v1/companies/{edinet_code}/analysis
保存先: s3://edinet/analysis/{YYYYMM}/analysis_{YYYYMM}.parquet

- ratios_bulk と同じ 4日分割方式
- history（年度別スコア履歴）を行展開して保存
- ai_summary テキストは JSON 文字列として保持
"""

import os
import sys
import json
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

TOTAL_SPLITS  = 8   # Pro 1,000req/日制限対応。ratios と同日並列実行しても合計1,000以下
SAVE_INTERVAL = 100


def get_split_codes(all_codes: list[str], split_index: int) -> list[str]:
    chunk = len(all_codes) // TOTAL_SPLITS + 1
    start = split_index * chunk
    return all_codes[start: start + chunk]


def parse_analysis(data: dict, edinet_code: str, target_month: str) -> list[dict]:
    """
    analysis レスポンスを行リストに変換。
    history の各年度行に edinet_code・ai_summary を付与。
    """
    if not data or not isinstance(data, dict):
        return []

    history    = data.get("history", [])
    ai_summary = data.get("ai_summary")
    ai_json    = json.dumps(ai_summary, ensure_ascii=False) if ai_summary else None

    rows = []
    for item in history:
        item["edinet_code"]    = edinet_code
        item["snapshot_month"] = target_month
        item["ai_summary_json"] = ai_json
        rows.append(item)

    return rows


def try_merge_final(s3, target_month: str) -> bool:
    dfs = []
    for i in range(TOTAL_SPLITS):
        df = load_parquet(s3, f"analysis/{target_month}/partial/split{i}.parquet")
        if df is None:
            return False
        dfs.append(df)
    merged = pd.concat(dfs, ignore_index=True)
    save_parquet(merged, s3, f"analysis/{target_month}/analysis_{target_month}.parquet")
    log.info(f"Merged analysis: {len(merged)} rows")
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
    log.info(f"=== fetch_analysis_bulk split={split_index} month={target_month} ===")

    s3      = get_r2_client()
    session = requests.Session()

    try:
        df_master = load_companies_master(s3)
        all_codes = get_all_edinet_codes(df_master)
        chunk     = len(all_codes) // TOTAL_SPLITS + 1
        codes     = all_codes[split_index * chunk: (split_index + 1) * chunk]
        log.info(f"Split {split_index}: {len(codes)} codes")

        df_existing = load_parquet(s3, f"analysis/{target_month}/partial/split{split_index}.parquet")
        done_codes  = set(df_existing["edinet_code"].unique()) if df_existing is not None else set()
        rows        = df_existing.to_dict("records") if df_existing is not None else []

        success = skip = 0
        for i, code in enumerate(codes):
            if code in done_codes:
                continue
            data = api_get(f"/v1/companies/{code}/analysis", session)
            parsed = parse_analysis(data, code, target_month)
            if parsed:
                rows.extend(parsed)
                success += 1
            else:
                skip += 1

            if (i + 1) % SAVE_INTERVAL == 0:
                save_parquet(pd.DataFrame(rows), s3,
                             f"analysis/{target_month}/partial/split{split_index}.parquet")
                log.info(f"  {i+1}/{len(codes)}: ok={success} skip={skip}")

        if rows:
            save_parquet(pd.DataFrame(rows), s3,
                         f"analysis/{target_month}/partial/split{split_index}.parquet")
        log.info(f"Split {split_index} done: ok={success} skip={skip} rows={len(rows)}")

        try_merge_final(s3, target_month)

        save_json({"last_run": start.isoformat(), "status": "success",
                   "split_index": split_index, "success": success, "skip": skip},
                  s3, f"meta/analysis_{target_month}_split{split_index}.json")

    except Exception as e:
        log.error(f"Error: {e}", exc_info=True)
        save_json({"last_run": start.isoformat(), "status": "error", "error": str(e)},
                  s3, f"meta/analysis_{target_month}_split{split_index}.json")
        raise


if __name__ == "__main__":
    main()
