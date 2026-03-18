"""
common.py - 共通ユーティリティ
R2クライアント・API呼び出し・保存ヘルパーを集約
"""

import os
import io
import json
import logging
from datetime import datetime, timezone, timedelta

import boto3
import pandas as pd
import requests

# ─────────────────────────────────────────
# 定数
# ─────────────────────────────────────────
EDINET_API_KEY   = os.environ["EDINET_API_KEY"]
R2_ACCOUNT_ID    = os.environ["R2_ACCOUNT_ID"]
R2_ACCESS_KEY_ID = os.environ["R2_ACCESS_KEY_ID"]
R2_SECRET_KEY    = os.environ["R2_SECRET_ACCESS_KEY"]
R2_BUCKET        = os.environ.get("R2_BUCKET_NAME", "edinet")   # 既存バケット名

BASE_URL         = "https://edinetdb.jp"
JST              = timezone(timedelta(hours=9))

log = logging.getLogger(__name__)


def setup_logging():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


# ─────────────────────────────────────────
# R2
# ─────────────────────────────────────────
def get_r2_client():
    return boto3.client(
        "s3",
        endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com",
        aws_access_key_id=R2_ACCESS_KEY_ID,
        aws_secret_access_key=R2_SECRET_KEY,
        region_name="auto",  # 追加
    )


def save_parquet(df: pd.DataFrame, s3, key: str):
    """DataFrameをParquetに変換してR2に保存"""
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow")
    buf.seek(0)
    s3.put_object(
        Bucket=R2_BUCKET,
        Key=key,
        Body=buf.getvalue(),
        ContentType="application/octet-stream",
    )
    log.info(f"Saved: s3://{R2_BUCKET}/{key} ({len(df)} rows)")


def load_parquet(s3, key: str) -> pd.DataFrame | None:
    """R2からParquetを読み込む。存在しない場合はNoneを返す"""
    try:
        obj = s3.get_object(Bucket=R2_BUCKET, Key=key)
        return pd.read_parquet(io.BytesIO(obj["Body"].read()))
    except Exception:
        return None


def save_json(data: dict, s3, key: str):
    s3.put_object(
        Bucket=R2_BUCKET,
        Key=key,
        Body=json.dumps(data, ensure_ascii=False, indent=2),
        ContentType="application/json",
    )


# ─────────────────────────────────────────
# API
# ─────────────────────────────────────────
def api_get(
    path: str,
    session: requests.Session,
    params: dict | None = None,
) -> dict | list | None:
    """
    EDINET DB API への GET リクエスト共通関数。
    404 → None を返す（スキップ扱い）
    429 → RuntimeError（処理中断）
    その他エラー → None を返す（スキップ扱い）
    """
    url = f"{BASE_URL}{path}"
    headers = {"X-API-Key": EDINET_API_KEY}

    try:
        resp = session.get(url, headers=headers, params=params or {}, timeout=30)
        remaining = resp.headers.get("X-RateLimit-Remaining", "?")
        monthly   = resp.headers.get("X-RateLimit-Monthly-Remaining", "?")

        if resp.status_code == 404:
            log.debug(f"404: {path}")
            return None
        if resp.status_code == 429:
            raise RuntimeError(
                f"Rate limit exceeded at {path} "
                f"(daily remaining={remaining}, monthly={monthly})"
            )

        resp.raise_for_status()
        log.debug(f"OK {path} (daily={remaining}, monthly={monthly})")
        return resp.json().get("data")

    except requests.RequestException as e:
        log.warning(f"Request error {path}: {e}")
        return None


# ─────────────────────────────────────────
# マスターデータ読み込み
# ─────────────────────────────────────────
def load_companies_master(s3) -> pd.DataFrame:
    """既存の dim_companies/current.parquet を読み込む"""
    df = load_parquet(s3, "dim_companies/current.parquet")
    if df is None:
        raise FileNotFoundError("dim_companies/current.parquet not found in R2")
    log.info(f"Loaded companies master: {len(df)} rows")
    return df


def get_all_edinet_codes(df_master: pd.DataFrame) -> list[str]:
    """マスターから edinet_code の一覧を返す"""
    return sorted(df_master["edinet_code"].dropna().unique().tolist())


def now_jst() -> datetime:
    return datetime.now(JST)


def this_month() -> str:
    return now_jst().strftime("%Y%m")
