"""
fetch_companies_master.py
全銘柄マスターを月次取得してR2に保存。差分（新規上場・廃止）も検出する。

取得元: GET /v1/companies?per_page=5000
保存先:
  s3://edinet/dim_companies/current.parquet        ← 最新版（上書き）
  s3://edinet/dim_companies/history/{YYYYMM}.parquet ← 月次スナップショット

差分検出:
  前月スナップショットと比較して新規上場・上場廃止をログに記録。
  meta/companies_{YYYYMM}_diff.json に保存。
"""

import sys
import io
import json
import logging

import pandas as pd
import requests

sys.path.insert(0, ".")
from common import (
    setup_logging, get_r2_client, save_parquet, load_parquet, save_json,
    api_get, now_jst, this_month, R2_BUCKET,
)

log = logging.getLogger(__name__)


def fetch_all_companies(session: requests.Session) -> pd.DataFrame:
    """1リクエストで全銘柄を取得"""
    data = api_get("/v1/companies", session, params={"per_page": 5000, "page": 1})
    if not data:
        raise RuntimeError("No companies data returned")
    df = pd.DataFrame(data)
    log.info(f"Fetched {len(df)} companies")
    return df


def detect_diff(df_new: pd.DataFrame, df_old: pd.DataFrame | None) -> dict:
    """前月との差分（新規上場・上場廃止）を検出"""
    if df_old is None:
        return {"new_listings": [], "delistings": [], "total_change": 0}

    codes_new = set(df_new["edinet_code"].dropna())
    codes_old = set(df_old["edinet_code"].dropna())

    new_listings = sorted(codes_new - codes_old)
    delistings   = sorted(codes_old - codes_new)

    if new_listings:
        names = df_new[df_new["edinet_code"].isin(new_listings)][["edinet_code","name"]].to_dict("records")
        log.info(f"新規上場 {len(new_listings)}社: {names}")
    if delistings:
        log.info(f"上場廃止 {len(delistings)}社: {delistings}")

    return {
        "new_listings": new_listings,
        "delistings":   delistings,
        "total_change": len(new_listings) - len(delistings),
        "total_new":    len(codes_new),
        "total_old":    len(codes_old),
    }


def load_prev_month_snapshot(s3, target_month: str) -> pd.DataFrame | None:
    """前月のスナップショットを読み込む"""
    now   = now_jst()
    pm    = now.month - 1
    py    = now.year
    if pm <= 0:
        pm += 12; py -= 1
    prev_month = f"{py}{pm:02d}"
    return load_parquet(s3, f"dim_companies/history/{prev_month}.parquet")


def main():
    setup_logging()
    start        = now_jst()
    target_month = this_month()
    log.info(f"=== fetch_companies_master start: {start.isoformat()} ===")

    s3      = get_r2_client()
    session = requests.Session()

    try:
        df = fetch_all_companies(session)
        df["snapshot_month"] = target_month
        df["fetched_at"]     = start.isoformat()

        # 前月との差分検出
        df_prev = load_prev_month_snapshot(s3, target_month)
        diff    = detect_diff(df, df_prev)

        # current（最新版・上書き）
        save_parquet(df, s3, "dim_companies/current.parquet")

        # history（月次スナップショット）
        save_parquet(df, s3, f"dim_companies/history/{target_month}.parquet")

        # 差分ログ
        save_json({
            "last_run":     start.isoformat(),
            "status":       "success",
            "snapshot_month": target_month,
            "total_companies": len(df),
            "diff":         diff,
        }, s3, f"meta/companies_{target_month}_diff.json")

        log.info(f"=== fetch_companies_master completed: {len(df)} companies ===")

    except Exception as e:
        log.error(f"Error: {e}", exc_info=True)
        save_json({"last_run": start.isoformat(), "status": "error", "error": str(e)},
                  s3, f"meta/companies_{target_month}_status.json")
        raise


if __name__ == "__main__":
    main()
