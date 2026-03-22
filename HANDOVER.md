# 引き継ぎドキュメント（HANDOVER.md）

新しいチャットではこのファイルの内容を冒頭に貼り付けて作業を続けてください。

---

## プロジェクト概要

EDINET DB APIからデータを取得し、Cloudflare R2に保存、ローカルDuckDBに蓄積してStreamlitで分析するシステム。

---

## 完了済み ✅

### システム構築
- 全21ファイル作成・GitHub push済み
- リポジトリ：https://github.com/ichi1843/edinetdb-data-collector
- R2接続・書き込み解決済み（`region_name="auto"` 追加 + トークンロールオーバー）

### 取得済みデータ（R2保存済み）
- `dim_companies/current.parquet`（3,838社）
- `ratios/202603/partial/split0.parquet`
- `analysis/202603/partial/split0.parquet`

---

## GitHub Secrets（全て設定済み）✅

| Secret名 | 状態 |
|---|---|
| `EDINET_API_KEY` | ✅ |
| `EDINET_R2_BUCKET_NAME` | ✅ |
| `R2_ACCOUNT_ID` | ✅ |
| `R2_ACCESS_KEY_ID` | ✅（ロールオーバー済み） |
| `R2_SECRET_ACCESS_KEY` | ✅（ロールオーバー済み） |

---

## 手動実行スケジュール（初期データ取得）

毎日1回、GitHub Actionsで以下を順番に実行。  
URL：https://github.com/ichi1843/edinetdb-data-collector/actions

| 日付 | ワークフロー | split_index | 内容 |
|---|---|---|---|
| 3/19 | `monthly_financials_update` | 0 | financials 6年分（split0） |
| 3/20 | `monthly_financials_update` | 1 | financials 6年分（split1） |
| 3/21 | `monthly_financials_update` | 2 | financials 6年分（split2） |
| 3/22 | `monthly_financials_update` | 3 | financials 6年分（split3） |
| 3/23 | `monthly_bulk` | 1 | ratios（split1） |
| 3/24 | `monthly_bulk` | 2 | ratios（split2） |
| 3/25 | `monthly_bulk` | 3 | ratios（split3） |
| 3/26 | `monthly_bulk` | 4 | ratios（split4） |
| 3/27 | `monthly_bulk` | 5 | ratios（split5） |
| 3/28 | `monthly_bulk` | 6 | ratios（split6） |
| 3/29 | `monthly_bulk` | 7 | ratios（split7） |
| 3/30 | `monthly_bulk` | 1 | analysis（split1） |
| 3/31 | `monthly_bulk` | 2 | analysis（split2） |
| 4/1  | `monthly_bulk` | 3 | analysis（split3） |
| 4/2  | `monthly_bulk` | 4 | analysis（split4） |
| 4/3  | `monthly_bulk` | 5 | analysis（split5） |
| 4/4  | `monthly_bulk` | 6 | analysis（split6） |
| 4/5  | `monthly_bulk` | 7 | analysis（split7） |

**→ 4月5日に初期取得完了予定**

> ※ `monthly_bulk` はratios・analysis両方実行するため split1〜7 を2周する。

---

## 4月以降（自動運用）

| タイミング | ワークフロー | 内容 |
|---|---|---|
| 毎月1日 | `monthly_rankings` | rankings + companies master |
| 毎月2〜9日 | `monthly_bulk` | ratios + analysis（差分） |
| 毎月10〜13日 | `monthly_financials_update` | financials（新年度のみ差分） |
| 毎週日〜水 | `weekly_earnings` | 決算短信 |
| 毎週土曜 | `weekly_cleanup` | R2古ファイル削除 |
| 毎年8月 | `annual_text_blocks` | 有報テキスト |

---

## 次のフェーズ（データ蓄積後）

1. `pull_to_local.py` でR2→ローカルParquet差分追記
2. DuckDBに蓄積
3. Streamlit分析画面の構築
4. J-Quants × EDINET統合スクリーニング（CAN SLIM/SEPA）

---

## ローカル環境

```
C:\Users\sakur\Documents\ClaudeCode\.Company_stock_investment\
├── edinet_pipeline\
│   ├── src\（14ファイル）
│   ├── .github\workflows\（6ファイル）
│   └── requirements.txt
└── data\
    └── edinet\（9フォルダ）
        ├── dim_companies\
        ├── fact_financials\
        ├── rankings\
        ├── ratios\
        ├── analysis\
        ├── industries\
        ├── industries_detail\
        ├── earnings\
        └── text_blocks\
```

---

## 既知の問題・メモ

- `backfill_trigger.py` には `financials` の処理が未実装（手動実行で代替）
- Node.js 20の非推奨警告が出るが2026年6月2日まで問題なし
- API制限：1,000req/日、月間約18,000req
