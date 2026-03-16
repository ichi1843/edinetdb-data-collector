"""
fetch_financials_update.py
全銘柄の financials を月次チェックして新年度データを差分追加する。

取得元: GET /v1/companies/{edinet_code}/financials
保存先: s3://edinet/fact_financials/fiscal_year={YYYY}/data_{YYYYMM}.parquet

設計:
  - 毎月1回、全銘柄の最新 fiscal_year を確認
  - R2に存在しない年度のデータのみ取得（差分追加）
  - 3,847社 × 1req = 最大3,847req → 4日分割で実行
  - 取得済み年度はスキップするためreq消費は初回以降激減

既存データ（fact_financials/fiscal_year=2019〜2024/）との共存:
  - 既存パスはそのまま維持
  - 新年度（2025〜）は同じパス形式で追加
  - DuckDBで read_parquet('s3://edinet/fact_financials/**/*.parquet') で統合読み込み可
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
    R2_BUCKET,
)

log = logging.getLogger(__name__)

TOTAL_SPLITS  = 4   # 月次なのでreqが少ない（差分のみ）→ 4分割で十分
SAVE_INTERVAL = 100
YEARS_TO_FETCH = 6  # APIは最大6年分


def get_existing_fiscal_years(s3) -> set[int]:
    """R2上に既に存在する fiscal_year の集合を返す"""
    existing = set()
    try:
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=R2_BUCKET, Prefix="fact_financials/"):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                # パス例: fact_financials/fiscal_year=2024/data.parquet
                for part in key.split("/"):
                    if part.startswith("fiscal_year="):
                        try:
                            yr = int(part.replace("fiscal_year=", ""))
                            existing.add(yr)
                        except ValueError:
                            pass
    except Exception as e:
        log.warning(f"Error listing existing fiscal years: {e}")
    log.info(f"Existing fiscal years in R2: {sorted(existing)}")
    return existing


def fetch_financials(edinet_code: str, session: requests.Session) -> list[dict] | None:
    """1社の financials を取得（全年度）"""
    data = api_get(
        f"/v1/companies/{edinet_code}/financials",
        session,
        params={"years": YEARS_TO_FETCH},
    )
    return data if isinstance(data, list) else None


def main():
    setup_logging()
    parser = argparse.ArgumentParser()
    parser.add_argument("--split-index", type=int,
                        default=int(os.environ.get("SPLIT_INDEX", 0)))
    parser.add_argument("--target-month", type=str, default=this_month())
    parser.add_argument("--force", action="store_true",
                        help="既存年度も再取得する（通常不要）")
    args = parser.parse_args()

    split_index  = args.split_index
    target_month = args.target_month
    start        = now_jst()
    log.info(f"=== fetch_financials_update split={split_index} month={target_month} ===")

    s3      = get_r2_client()
    session = requests.Session()

    try:
        # 担当コードを決定
        df_master = load_companies_master(s3)
        all_codes = get_all_edinet_codes(df_master)
        chunk     = len(all_codes) // TOTAL_SPLITS + 1
        codes     = all_codes[split_index * chunk: (split_index + 1) * chunk]
        log.info(f"Split {split_index}: {len(codes)} codes")

        # R2に既存の fiscal_year を確認
        existing_years = get_existing_fiscal_years(s3) if not args.force else set()

        # 年度別にデータを蓄積
        year_rows: dict[int, list] = {}
        success = skip = new_years_found = 0

        partial_key = f"fact_financials/_partial/{target_month}_split{split_index}.json"

        for i, code in enumerate(codes):
            rows = fetch_financials(code, session)
            if not rows:
                skip += 1
                continue

            for row in rows:
                fy = row.get("fiscal_year")
                if not fy:
                    continue
                # 既存年度はスキップ（--force 時は除く）
                if fy in existing_years and not args.force:
                    continue
                row["edinet_code"]    = code
                row["snapshot_month"] = target_month
                year_rows.setdefault(fy, []).append(row)
                new_years_found += 1

            success += 1

            if (i + 1) % SAVE_INTERVAL == 0:
                log.info(f"  {i+1}/{len(codes)}: ok={success} skip={skip} new_data={new_years_found}")

        log.info(f"Split {split_index} done: ok={success} skip={skip}")

        # 年度別に保存（既存パスと同じ形式）
        for fy, rows in year_rows.items():
            df = pd.DataFrame(rows)
            key = f"fact_financials/fiscal_year={fy}/{target_month}_split{split_index}.parquet"
            save_parquet(df, s3, key)
            log.info(f"  fiscal_year={fy}: {len(df)} rows")

        save_json({
            "last_run":       start.isoformat(),
            "status":         "success",
            "split_index":    split_index,
            "target_month":   target_month,
            "success":        success,
            "skip":           skip,
            "new_years":      sorted(year_rows.keys()),
            "new_data_rows":  new_years_found,
        }, s3, f"meta/financials_{target_month}_split{split_index}.json")

    except Exception as e:
        log.error(f"Error: {e}", exc_info=True)
        save_json({"last_run": start.isoformat(), "status": "error",
                   "split_index": split_index, "error": str(e)},
                  s3, f"meta/financials_{target_month}_split{split_index}.json")
        raise


if __name__ == "__main__":
    main()
