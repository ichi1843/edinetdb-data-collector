"""
fetch_industries_detail.py
全33業種の企業一覧＋業種平均値を取得してR2に保存。

取得元: GET /v1/industries/{slug} × 33業種
保存先: s3://edinet/industries_detail/{YYYYMM}/industries_detail_{YYYYMM}.parquet

- 33 req で全業種の企業別データを取得
- slug・企業名・ROE・営業利益率など業種比較に活用
- industries.py（全業種サマリー）の詳細版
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


def fetch_industry_slugs(session: requests.Session) -> list[str]:
    """まず /v1/industries で全slugを取得"""
    data = api_get("/v1/industries", session)
    if not data:
        raise RuntimeError("Failed to fetch industries list")
    slugs = [item["slug"] for item in data if "slug" in item]
    log.info(f"Found {len(slugs)} industry slugs")
    return slugs


def fetch_all_industry_details(session: requests.Session) -> pd.DataFrame:
    """全slugの企業一覧を取得して1つのDataFrameに統合"""
    slugs   = fetch_industry_slugs(session)
    all_rows = []

    for slug in slugs:
        log.info(f"Fetching industry detail: {slug}")
        data = api_get(f"/v1/industries/{slug}", session)
        if not data:
            log.warning(f"No data: {slug}")
            continue

        # レスポンスは {"companies": [...], "benchmark": {...}} 形式
        companies = data if isinstance(data, list) else data.get("companies", data)
        if isinstance(companies, list):
            for row in companies:
                row["industry_slug"] = slug
                all_rows.append(row)
        log.info(f"  → {len(companies) if isinstance(companies, list) else 0} companies")

    df = pd.DataFrame(all_rows)
    log.info(f"Total: {len(df)} rows ({len(slugs)} industries)")
    return df


def main():
    setup_logging()
    start        = now_jst()
    target_month = this_month()
    log.info(f"=== fetch_industries_detail start: {start.isoformat()} ===")

    s3      = get_r2_client()
    session = requests.Session()

    try:
        df = fetch_all_industry_details(session)
        if df.empty:
            raise RuntimeError("No industry detail data")

        df["snapshot_month"] = target_month
        df["fetched_at"]     = start.isoformat()

        key = f"industries_detail/{target_month}/industries_detail_{target_month}.parquet"
        save_parquet(df, s3, key)
        save_json({"last_run": start.isoformat(), "status": "success",
                   "total_rows": len(df)},
                  s3, f"meta/industries_detail_{target_month}_status.json")

        log.info(f"=== fetch_industries_detail completed: {len(df)} rows ===")

    except Exception as e:
        log.error(f"Error: {e}", exc_info=True)
        save_json({"last_run": start.isoformat(), "status": "error", "error": str(e)},
                  s3, f"meta/industries_detail_{target_month}_status.json")
        raise


if __name__ == "__main__":
    main()
