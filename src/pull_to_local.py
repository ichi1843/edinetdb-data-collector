"""
pull_to_local.py
R2の新着データをローカルParquet＋DuckDBに差分追記する。

【設計思想】
  R2   = 中継バッファ（直近3ヶ月）
  ローカル = 本体（10年分）
    ├── Parquet: local_data/{table}/{YYYYMM or YYYY}/ファイル
    └── DuckDB:  edinet.duckdb（Parquetを参照するVIEW）

【ローカルディレクトリ構成】
  {LOCAL_DATA_DIR}/
  ├── rankings/         rankings_{YYYYMM}.parquet
  ├── ratios/           ratios_{YYYYMM}.parquet
  ├── analysis/         analysis_{YYYYMM}.parquet
  ├── industries/       industries_{YYYYMM}.parquet
  ├── industries_detail/ industries_detail_{YYYYMM}.parquet
  ├── earnings/         earnings_{YYYYMMDD}.parquet
  └── text_blocks/      text_blocks_{YYYY}.parquet

DuckDBはParquetファイルを直接参照するVIEWとして管理。
ファイルが増えると自動的にクエリ対象に追加される。
"""

import os
import io
import sys
import json
import shutil
import logging
import argparse
from pathlib import Path
from datetime import datetime

import boto3
import pandas as pd
import duckdb

sys.path.insert(0, ".")
from common import setup_logging, now_jst, R2_BUCKET

log = logging.getLogger(__name__)

R2_ACCOUNT_ID    = os.environ["R2_ACCOUNT_ID"]
R2_ACCESS_KEY_ID = os.environ["R2_ACCESS_KEY_ID"]
R2_SECRET_KEY    = os.environ["R2_SECRET_ACCESS_KEY"]

# ローカルのベースディレクトリ（環境変数で上書き可）
LOCAL_DATA_DIR = Path(os.environ.get(
    "EDINET_LOCAL_DIR",
    os.path.expanduser("~/.Company_stock_investment/data/edinet")
))
DUCKDB_PATH = LOCAL_DATA_DIR.parent / "edinet.duckdb"

# R2プレフィックス → ローカルサブディレクトリ のマッピング
# partial/ を除く最終ファイルのみ対象
TARGETS = {
    "dim_companies":     {"r2_prefix": "dim_companies/",     "local_dir": "dim_companies"},
    "fact_financials":   {"r2_prefix": "fact_financials/",   "local_dir": "fact_financials"},
    "rankings":          {"r2_prefix": "rankings/",          "local_dir": "rankings"},
    "ratios":            {"r2_prefix": "ratios/",            "local_dir": "ratios"},
    "analysis":          {"r2_prefix": "analysis/",          "local_dir": "analysis"},
    "industries":        {"r2_prefix": "industries/",        "local_dir": "industries"},
    "industries_detail": {"r2_prefix": "industries_detail/", "local_dir": "industries_detail"},
    "earnings":          {"r2_prefix": "earnings/",          "local_dir": "earnings"},
    "text_blocks":       {"r2_prefix": "text_blocks/",       "local_dir": "text_blocks"},
}

PULL_LOG_PATH = LOCAL_DATA_DIR / "_pull_log.json"


def get_r2_client():
    return boto3.client(
        "s3",
        endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com",
        aws_access_key_id=R2_ACCESS_KEY_ID,
        aws_secret_access_key=R2_SECRET_KEY,
    )


def list_final_files(s3, prefix: str) -> list[str]:
    """partial/ を除く .parquet ファイルのキー一覧"""
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=R2_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if "/partial/" not in key and key.endswith(".parquet"):
                keys.append(key)
    return sorted(keys)


def load_pull_log() -> set[str]:
    """取得済みR2キーのセットを返す"""
    if not PULL_LOG_PATH.exists():
        return set()
    with open(PULL_LOG_PATH) as f:
        data = json.load(f)
    return set(data.get("pulled_keys", []))


def save_pull_log(pulled_keys: set[str]):
    PULL_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(PULL_LOG_PATH, "w") as f:
        json.dump({
            "pulled_keys": sorted(pulled_keys),
            "updated_at": now_jst().isoformat(),
            "total": len(pulled_keys),
        }, f, ensure_ascii=False, indent=2)


def pull_file(s3, r2_key: str, local_dir: Path, dry_run: bool) -> Path | None:
    """
    1ファイルをR2からローカルにダウンロード。
    ファイル名はR2キーのbasename をそのまま使用。
    返り値: 保存したローカルパス（dry_runはNone）
    """
    filename   = Path(r2_key).name
    local_path = local_dir / filename

    if dry_run:
        log.info(f"  [DRY RUN] {r2_key} → {local_path}")
        return None

    local_dir.mkdir(parents=True, exist_ok=True)
    obj = s3.get_object(Bucket=R2_BUCKET, Key=r2_key)
    data = obj["Body"].read()

    with open(local_path, "wb") as f:
        f.write(data)

    size_mb = len(data) / 1024 / 1024
    log.info(f"  ✅ {r2_key} → {local_path} ({size_mb:.1f}MB)")
    return local_path


def update_duckdb_views(con: duckdb.DuckDBPyConnection):
    """
    ローカルParquetファイルをすべて参照するDuckDB VIEWを再作成。
    ファイルが増えると自動的にクエリ対象に追加される。
    """
    for name, cfg in TARGETS.items():
        local_dir = LOCAL_DATA_DIR / cfg["local_dir"]
        if not local_dir.exists():
            continue

        parquet_files = list(local_dir.glob("**/*.parquet"))
        if not parquet_files:
            continue

        # glob パターンでVIEWを作成（ファイル追加時に自動反映）
        glob_pattern = str(local_dir / "**" / "*.parquet").replace("\\", "/")
        view_name    = f"edinet_{name}"

        con.execute(f"CREATE OR REPLACE VIEW {view_name} AS "
                    f"SELECT * FROM read_parquet('{glob_pattern}', hive_partitioning=false)")
        log.info(f"  VIEW updated: {view_name} ({len(parquet_files)} files)")


def print_summary(con: duckdb.DuckDBPyConnection):
    """ローカルDuckDBの現状サマリーを表示"""
    print("\n" + "="*60)
    print("ローカルDuckDB 現状サマリー")
    print("="*60)
    for name in TARGETS:
        view_name = f"edinet_{name}"
        try:
            count = con.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()[0]
            months = con.execute(
                f"SELECT MIN(snapshot_month), MAX(snapshot_month) "
                f"FROM {view_name} WHERE snapshot_month IS NOT NULL"
            ).fetchone()
            span = f"{months[0]}〜{months[1]}" if months and months[0] else "—"
            print(f"  {view_name:30s}: {count:>8,} rows  期間: {span}")
        except Exception:
            print(f"  {view_name:30s}: (未作成)")
    print("="*60 + "\n")


def main():
    setup_logging()
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", choices=list(TARGETS.keys()) + ["all"], default="all")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--summary", action="store_true", help="サマリー表示のみ")
    args = parser.parse_args()

    targets = TARGETS if args.target == "all" else {args.target: TARGETS[args.target]}
    start   = now_jst()

    log.info(f"=== pull_to_local start: {start.isoformat()} ===")
    log.info(f"LOCAL_DATA_DIR: {LOCAL_DATA_DIR}")

    s3           = get_r2_client()
    pulled_keys  = load_pull_log()
    new_keys     = []

    if not args.summary:
        for name, cfg in targets.items():
            log.info(f"--- {name} ---")
            r2_keys  = list_final_files(s3, cfg["r2_prefix"])
            pending  = [k for k in r2_keys if k not in pulled_keys]
            log.info(f"  R2 total={len(r2_keys)}, new={len(pending)}")

            local_dir = LOCAL_DATA_DIR / cfg["local_dir"]
            for key in pending:
                path = pull_file(s3, key, local_dir, args.dry_run)
                if path:
                    pulled_keys.add(key)
                    new_keys.append(key)

        if not args.dry_run:
            save_pull_log(pulled_keys)

    # DuckDB VIEW 更新
    LOCAL_DATA_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DUCKDB_PATH))
    update_duckdb_views(con)
    print_summary(con)
    con.close()

    if not args.summary:
        print(f"新着ファイル: {len(new_keys)} 件")
        if new_keys:
            for k in new_keys:
                print(f"  {k}")


if __name__ == "__main__":
    main()
