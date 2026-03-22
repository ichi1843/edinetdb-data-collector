"""
cleanup_old_data.py
R2上の古いデータを自動削除する。

設計思想:
  R2 = 差分取得の中継バッファ（直近3ヶ月のみ保持）
  ローカル = 本体DB（10年分・DuckDB）

  GitHub Actions で週次実行し、3ヶ月より古いファイルを削除。
  ローカルへの pull が完了している前提で削除する。

削除対象:
  - ratios/{YYYYMM}/          3ヶ月より古い月
  - analysis/{YYYYMM}/        同上
  - rankings/{YYYYMM}/        同上
  - industries/               3ヶ月より古いファイル
  - earnings/{YYYYMM}/        同上
  - text_blocks/{YYYY}/       5年より古い年
  - meta/                     6ヶ月より古いstatusファイル（ログ代わりに少し残す）
"""

import sys
import logging
from datetime import datetime, timedelta

sys.path.insert(0, ".")
from common import setup_logging, get_r2_client, save_json, now_jst, R2_BUCKET

log = logging.getLogger(__name__)

# R2に保持する期間（ヶ月）
RETENTION_MONTHS = 3
META_RETENTION_MONTHS = 6

# 削除対象のプレフィックス（月別ディレクトリを持つもの）
MONTHLY_PREFIXES = ["ratios", "analysis", "rankings", "earnings", "industries_detail"]


def get_cutoff_month(months_ago: int) -> str:
    """N ヶ月前の YYYYMM を返す"""
    now = now_jst()
    year  = now.year
    month = now.month - months_ago
    while month <= 0:
        month += 12
        year  -= 1
    return f"{year}{month:02d}"


def list_keys_under_prefix(s3, prefix: str) -> list[str]:
    """指定プレフィックス配下の全キーを返す"""
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=R2_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return keys


def delete_keys(s3, keys: list[str], dry_run: bool = False) -> int:
    """キーリストを一括削除。dry_run=True なら削除せずログのみ"""
    if not keys:
        return 0

    if dry_run:
        for k in keys:
            log.info(f"[DRY RUN] Would delete: {k}")
        return len(keys)

    # R2の delete_objects は1回1000件まで
    deleted = 0
    for i in range(0, len(keys), 1000):
        batch = [{"Key": k} for k in keys[i:i+1000]]
        resp = s3.delete_objects(Bucket=R2_BUCKET, Delete={"Objects": batch})
        deleted += len(resp.get("Deleted", []))
        errors = resp.get("Errors", [])
        if errors:
            for e in errors:
                log.warning(f"Delete error: {e['Key']} - {e['Message']}")

    log.info(f"Deleted {deleted} files")
    return deleted


def cleanup_monthly_data(s3, dry_run: bool) -> dict:
    """ratios/analysis/rankings/earnings の古い月ディレクトリを削除"""
    cutoff = get_cutoff_month(RETENTION_MONTHS)
    log.info(f"Cutoff month: {cutoff} (keeping last {RETENTION_MONTHS} months)")

    total_deleted = 0
    details = {}

    for prefix in MONTHLY_PREFIXES:
        to_delete = []
        all_keys = list_keys_under_prefix(s3, f"{prefix}/")
        for key in all_keys:
            parts = key.split("/")
            if len(parts) < 2:
                continue
            month_dir = parts[1]
            if len(month_dir) == 6 and month_dir.isdigit():
                if month_dir < cutoff:
                    to_delete.append(key)

        if to_delete:
            log.info(f"{prefix}/: {len(to_delete)} files to delete (oldest month < {cutoff})")
            deleted = delete_keys(s3, to_delete, dry_run)
            total_deleted += deleted
            details[prefix] = {"deleted": deleted, "files": to_delete if dry_run else len(to_delete)}
        else:
            log.info(f"{prefix}/: nothing to delete")
            details[prefix] = {"deleted": 0}

    return {"total_deleted": total_deleted, "details": details}


def cleanup_industries(s3, dry_run: bool) -> dict:
    """industries/ の古いファイルを削除"""
    cutoff = get_cutoff_month(RETENTION_MONTHS)
    all_keys = list_keys_under_prefix(s3, "industries/")
    to_delete = []

    for key in all_keys:
        filename = key.split("/")[-1]
        if filename.startswith("industries_") and filename.endswith(".parquet"):
            month = filename.replace("industries_", "").replace(".parquet", "")
            if len(month) == 6 and month.isdigit() and month < cutoff:
                to_delete.append(key)

    if to_delete:
        log.info(f"industries/: {len(to_delete)} files to delete")
        deleted = delete_keys(s3, to_delete, dry_run)
    else:
        log.info("industries/: nothing to delete")
        deleted = 0

    return {"deleted": deleted}


def cleanup_text_blocks(s3, dry_run: bool, retain_years: int = 5) -> dict:
    """text_blocks/ の5年超えファイルを削除"""
    cutoff_year = str(now_jst().year - retain_years)
    all_keys = list_keys_under_prefix(s3, "text_blocks/")
    to_delete = []

    for key in all_keys:
        parts = key.split("/")
        if len(parts) >= 2:
            year_dir = parts[1]
            if len(year_dir) == 4 and year_dir.isdigit() and year_dir < cutoff_year:
                to_delete.append(key)

    if to_delete:
        log.info(f"text_blocks/: {len(to_delete)} files to delete (< {cutoff_year})")
        deleted = delete_keys(s3, to_delete, dry_run)
    else:
        log.info("text_blocks/: nothing to delete")
        deleted = 0

    return {"deleted": deleted}


def cleanup_meta(s3, dry_run: bool) -> dict:
    """meta/ の古いステータスファイルを削除（少し長めに6ヶ月保持）"""
    cutoff_date = (now_jst().replace(day=1) -
                   __import__("datetime").timedelta(days=META_RETENTION_MONTHS * 30)
                   ).strftime("%Y%m")
    all_keys = list_keys_under_prefix(s3, "meta/")
    to_delete = []

    for key in all_keys:
        filename = key.split("/")[-1]
        for part in filename.replace(".json", "").split("_"):
            if len(part) >= 6 and part[:6].isdigit():
                month = part[:6]
                if month < cutoff_date:
                    to_delete.append(key)
                    break

    if to_delete:
        log.info(f"meta/: {len(to_delete)} files to delete")
        deleted = delete_keys(s3, to_delete, dry_run)
    else:
        log.info("meta/: nothing to delete")
        deleted = 0

    return {"deleted": deleted}


def main():
    import argparse
    setup_logging()

    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true",
                        help="削除せずに対象ファイルをログ出力のみ")
    args = parser.parse_args()

    start   = now_jst()
    today   = start.strftime("%Y%m%d")
    dry_run = args.dry_run

    log.info(f"=== cleanup_old_data start: {today} dry_run={dry_run} ===")

    s3 = get_r2_client()

    try:
        monthly_result     = cleanup_monthly_data(s3, dry_run)
        industries_result  = cleanup_industries(s3, dry_run)
        text_blocks_result = cleanup_text_blocks(s3, dry_run)
        meta_result        = cleanup_meta(s3, dry_run)

        total = (monthly_result["total_deleted"] +
                 industries_result["deleted"] +
                 text_blocks_result["deleted"] +
                 meta_result["deleted"])

        log.info(f"=== cleanup complete: {total} files {'would be ' if dry_run else ''}deleted ===")

        save_json({
            "last_run": start.isoformat(),
            "status": "success",
            "dry_run": dry_run,
            "total_deleted": total,
            "retention_months": RETENTION_MONTHS,
            "cutoff_month": get_cutoff_month(RETENTION_MONTHS),
            "monthly": monthly_result,
            "industries": industries_result,
            "text_blocks": text_blocks_result,
            "meta": meta_result,
        }, s3, f"meta/cleanup_{today}.json")

    except Exception as e:
        log.error(f"Error: {e}", exc_info=True)
        save_json({"last_run": start.isoformat(), "status": "error", "error": str(e)},
                  s3, f"meta/cleanup_{today}_error.json")
        raise


if __name__ == "__main__":
    main()
