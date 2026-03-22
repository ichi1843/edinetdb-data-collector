# edinetdb-data-collector

EDINET DB APIからデータを取得し、Cloudflare R2に保存、ローカルDuckDBに蓄積してStreamlitで分析するデータパイプライン。

## システム構成

```
EDINET DB API
    ↓
GitHub Actions（自動スケジュール実行）
    ↓
Cloudflare R2（直近3ヶ月バッファ）
    ↓
ローカル Parquet + DuckDB（10年分蓄積）
    ↓
Streamlit（分析・スクリーニング）
```

## ディレクトリ構成

```
edinetdb-data-collector/
├── src/
│   ├── common.py                   # R2・API・ログ共通処理
│   ├── fetch_companies_master.py   # 全銘柄マスター月次取得
│   ├── fetch_financials_update.py  # financials差分追加
│   ├── fetch_rankings.py           # 全19指標ランキング
│   ├── fetch_ratios_bulk.py        # 全銘柄ratios（8分割）
│   ├── fetch_analysis_bulk.py      # 全銘柄analysis（8分割）
│   ├── fetch_industries.py         # 業種サマリー
│   ├── fetch_industries_detail.py  # 業種別企業一覧
│   ├── fetch_earnings_bulk.py      # 決算短信（週次）
│   ├── fetch_text_blocks_bulk.py   # 有報テキスト（年次）
│   ├── cleanup_old_data.py         # R2古ファイル削除
│   ├── pull_to_local.py            # R2→ローカルParquet差分追記
│   ├── backfill_check.py           # 不足月検出
│   └── backfill_trigger.py         # GitHub Actions自動トリガー
├── .github/workflows/
│   ├── monthly_rankings.yml        # 毎月1日
│   ├── monthly_bulk.yml            # 毎月2〜9日
│   ├── monthly_financials_update.yml # 毎月10〜13日
│   ├── weekly_earnings.yml         # 毎週日〜水
│   ├── annual_text_blocks.yml      # 毎年8月
│   └── weekly_cleanup.yml          # 毎週土曜
├── requirements.txt
├── README.md
└── HANDOVER.md                     # 引き継ぎドキュメント
```

## GitHub Secrets（要設定）

| Secret名 | 説明 |
|---|---|
| `EDINET_API_KEY` | EDINET DB APIキー |
| `EDINET_R2_BUCKET_NAME` | R2バケット名（`edinet`） |
| `R2_ACCOUNT_ID` | CloudflareアカウントID |
| `R2_ACCESS_KEY_ID` | R2 APIトークン Access Key ID |
| `R2_SECRET_ACCESS_KEY` | R2 APIトークン Secret Access Key |

## 自動実行スケジュール

| タイミング | ワークフロー | 内容 | 消費req |
|---|---|---|---|
| 毎月1日 | `monthly_rankings` | rankings + companies master | ~53req |
| 毎月2〜9日 | `monthly_bulk` | ratios + analysis（8分割） | ~960req/日 |
| 毎月10〜13日 | `monthly_financials_update` | financials差分 | ~960req/日 |
| 毎週日〜水 | `weekly_earnings` | 決算短信 | ~500req |
| 毎週土曜 | `weekly_cleanup` | R2古ファイル削除 | 0req |
| 毎年8月 | `annual_text_blocks` | 有報テキスト | ~3,838req |

> API制限：1,000req/日、月間約18,000req（EDINET DB Proプラン）

## R2バケット構成

```
edinet/
├── dim_companies/
│   └── current.parquet
├── fact_financials/
│   └── fiscal_year={YYYY}/
├── rankings/
├── ratios/
│   └── {YYYYMM}/partial/
├── analysis/
│   └── {YYYYMM}/partial/
├── industries/
├── industries_detail/
├── earnings/
├── text_blocks/
└── meta/
```

## ローカルデータ構成

```
C:\Users\sakur\Documents\ClaudeCode\.Company_stock_investment\
├── edinet_pipeline\    ← このリポジトリ
└── data\
    └── edinet\         ← pull_to_local.py で同期
```

## セットアップ

```bash
pip install -r requirements.txt
```

## 引き継ぎ

作業の進捗・未解決事項は [HANDOVER.md](./HANDOVER.md) を参照。
