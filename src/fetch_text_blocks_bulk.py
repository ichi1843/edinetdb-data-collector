"""
fetch_text_blocks_bulk.py
全銘柄の有報テキスト（text-blocks）を年次取得してR2に保存。

取得元: GET /v1/companies/{edinet_code}/text-blocks?fiscal_year={YYYY}&full=true
保存先: s3://edinet/text_blocks/{YYYY}/partial/split{N}.parquet
        s3://edinet/text_blocks/{YYYY}/text_blocks_{YYYY}.parquet  ← 全split完了後

容量試算:
  3,847社 × 平均30KB × 4セクション = 約460MB/年
  ただしParquet圧縮後は約100〜150MB/年

取得頻度: 年次（7〜8月推奨 = 有報提出ピーク後）
分割: 8分割（ratios/analysisと同じ方式）
req消費: 約480req/日 × 8日 = 3,847req/年

【注意】
text-blocksは大容量のため、full=trueで全文取得する。
Parquetに格納する際はsection別に列化（行を増やさず列で管理）して
検索・フィルタしやすい形にする。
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
    api_get, load_companies_master, get_all_edinet_codes, now_jst,
)

log = logging.getLogger(__name__)

TOTAL_SPLITS  = 8
SAVE_INTERVAL = 50   # テキストは重いので50件ごとに保存

# 有報の4セクション
SECTIONS = [
    "business_overview",
    "business_risks",
    "management_analysis",
    "management_policy",
]


def fetch_text_blocks(edinet_code: str, fiscal_year: int,
                      session: requests.Session) -> dict | None:
    """
    1社分のtext-blocksを取得。
    レスポンス: [{"section": "business_overview", "text": "..."}, ...]
    → {"business_overview": "...", "business_risks": "...", ...} に変換して返す
    """
    data = api_get(
        f"/v1/companies/{edinet_code}/text-blocks",
        session,
        params={"fiscal_year": fiscal_year, "full": "true"},
    )
    if not data or not isinstance(data, list):
        return None

    # セクション別に列化
    result = {"edinet_code": edinet_code, "fiscal_year": fiscal_year}
    for item in data:
        section = item.get("section", "")
        text    = item.get("text", "")
        if section in SECTIONS:
            result[section] = text

    # 1セクションも取れなかったらNone
    if not any(result.get(s) for s in SECTIONS):
        return None

    return result


def try_merge_final(s3, fiscal_year: int) -> bool:
    dfs = []
    for i in range(TOTAL_SPLITS):
        df = load_parquet(s3, f"text_blocks/{fiscal_year}/partial/split{i}.parquet")
        if df is None:
            return False
        dfs.append(df)
    merged = pd.concat(dfs, ignore_index=True)
    save_parquet(merged, s3, f"text_blocks/{fiscal_year}/text_blocks_{fiscal_year}.parquet")
    log.info(f"Merged text_blocks: {len(merged)} rows → text_blocks_{fiscal_year}.parquet")
    return True


def main():
    setup_logging()
    parser = argparse.ArgumentParser()
    parser.add_argument("--split-index", type=int,
                        default=int(os.environ.get("SPLIT_INDEX", 0)))
    parser.add_argument("--fiscal-year", type=int,
                        default=now_jst().year - 1,   # デフォルト: 前年度
                        help="取得対象年度（例: 2024）")
    args = parser.parse_args()

    split_index = args.split_index
    fiscal_year = args.fiscal_year
    start       = now_jst()

    log.info(f"=== fetch_text_blocks_bulk split={split_index} year={fiscal_year} ===")

    s3      = get_r2_client()
    session = requests.Session()

    try:
        df_master = load_companies_master(s3)
        all_codes = get_all_edinet_codes(df_master)
        chunk     = len(all_codes) // TOTAL_SPLITS + 1
        codes     = all_codes[split_index * chunk: (split_index + 1) * chunk]
        log.info(f"Split {split_index}: {len(codes)} codes")

        partial_key = f"text_blocks/{fiscal_year}/partial/split{split_index}.parquet"
        df_existing = load_parquet(s3, partial_key)
        done_codes  = set(df_existing["edinet_code"].unique()) if df_existing is not None else set()
        rows        = df_existing.to_dict("records") if df_existing is not None else []
        if done_codes:
            log.info(f"Resuming: {len(done_codes)} done")

        success = skip = 0
        for i, code in enumerate(codes):
            if code in done_codes:
                continue
            result = fetch_text_blocks(code, fiscal_year, session)
            if result:
                rows.append(result)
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

        try_merge_final(s3, fiscal_year)

        save_json({"last_run": start.isoformat(), "status": "success",
                   "split_index": split_index, "fiscal_year": fiscal_year,
                   "success": success, "skip": skip},
                  s3, f"meta/text_blocks_{fiscal_year}_split{split_index}.json")

    except Exception as e:
        log.error(f"Error: {e}", exc_info=True)
        save_json({"last_run": start.isoformat(), "status": "error",
                   "split_index": split_index, "error": str(e)},
                  s3, f"meta/text_blocks_{fiscal_year}_split{split_index}.json")
        raise


if __name__ == "__main__":
    main()
