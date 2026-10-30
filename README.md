# Meta Ads ETL

Pipeline ETL untuk mengekstrak data kampanye, adset, ad, insights harian, dan snapshot budget dari Meta Marketing API ke Google BigQuery. Dijalankan otomatis setiap hari melalui GitHub Actions.

> Documentation is available in both Bahasa Indonesia and English. English version starts at [English Documentation](#english-documentation).

---

# Dokumentasi (Bahasa Indonesia)

## Daftar Isi

1. [Overview](#1-overview)
2. [Arsitektur & Alur Data](#2-arsitektur--alur-data)
3. [Tabel Tujuan](#3-tabel-tujuan)
4. [Jadwal & Eksekusi](#4-jadwal--eksekusi)
5. [Konfigurasi](#5-konfigurasi)
6. [Struktur Repository](#6-struktur-repository)
7. [Langkah Pipeline](#7-langkah-pipeline)
8. [Data Quality & Validasi](#8-data-quality--validasi)
9. [Setup & Menjalankan Lokal](#9-setup--menjalankan-lokal)
10. [Troubleshooting](#10-troubleshooting)
11. [Dependencies](#11-dependencies)

## 1. Overview

Repository ini berisi satu pipeline ETL yang mengambil data dari **Meta Marketing API** dan memuatnya ke **Google BigQuery** pada dataset `raw`.

Business/ad account yang dicakup:

| Business | Ad Account ID | Token Group |
|----------|---------------|-------------|
| ESC | `1628780491558772` | `ESC_ESL` |
| ESL | `920425547333015` | `ESC_ESL` |
| EHL | `2157422891666239` | `EHL_SKIN_SLIM` |
| SKIN+ | `442218880261676` | `EHL_SKIN_SLIM` |
| SLIM+ | `1351762923408868` | `EHL_SKIN_SLIM` |

Pemetaan akun didefinisikan pada `ACCOUNT_MAP` di `src/meta_ads_etl.py`.

## 2. Arsitektur & Alur Data

```
Meta Marketing API
      │
      ▼
  Extract  ──►  Normalize  ──►  Validate  ──►  Load Staging
                                                    │
                                                    ▼
                                             MERGE (BigQuery)
                                                    │
                                                    ▼
                                          Post-load Validation
                                                    │
                                                    ▼
                                          Freshness Logging
```

Strategi utama:

- **Master tables** (`campaigns`, `adsets`, `ads`) dimuat dengan `MERGE` sehingga baris lama diperbarui, bukan dihapus.
- **Insights** memakai *rolling lookback* (default 7 hari) lalu `MERGE`, untuk menangkap perubahan atribusi pada data beberapa hari terakhir.
- **Budget** disimpan sebagai *daily snapshot* (satu baris per adset per hari) lalu `MERGE`.
- **Riwayat tidak pernah di-truncate.** Tabel produksi tidak pernah dikosongkan.
- **Recovery ad yang hilang:** jika sebuah `ad_id` muncul di insights tetapi tidak ada di hasil `/ads` saat ini, script mengecek tabel historis BigQuery lalu mencoba lookup langsung ke Meta API sebelum dinyatakan gagal.

## 3. Tabel Tujuan

Dataset default: `raw` (dapat diubah lewat `BQ_DATASET_ID`).

| Tabel | Deskripsi | Key |
|-------|-----------|-----|
| `raw.meta_campaigns` | Master campaign | `ad_account_id`, `campaign_id` |
| `raw.meta_adsets` | Master adset + budget | `ad_account_id`, `adset_id` |
| `raw.meta_ads` | Master ad | `ad_account_id`, `ad_id` |
| `raw.meta_ads_insights_daily` | Metrics harian per ad | `date`, `ad_account_id`, `ad_id` |
| `raw.meta_ads_historical_budget` | Snapshot budget harian per adset | `snapshot_date`, `ad_account_id`, `adset_id` |

Tabel staging (sementara, di-truncate setiap run):

- `_staging_meta_campaigns`
- `_staging_meta_adsets`
- `_staging_meta_ads`
- `_staging_meta_ads_insights_daily`

### Kolom Utama

**`meta_campaigns`**
`ad_account_id`, `business`, `campaign_id`, `campaign_name`, `status`, `effective_status`, `created_time`, `updated_time`, `etl_loaded_at` (+ `campaign_type` saat insert).

**`meta_adsets`**
`ad_account_id`, `business`, `campaign_id`, `adset_id`, `adset_name`, `status`, `effective_status`, `created_time`, `updated_time`, `start_time`, `end_time`, `daily_budget`, `lifetime_budget`, `budget_remaining`, `etl_loaded_at`.

**`meta_ads`**
`ad_account_id`, `business`, `campaign_id`, `adset_id`, `ad_id`, `ad_name`, `status`, `effective_status`, `created_time`, `updated_time`, `etl_loaded_at`.

**`meta_ads_insights_daily`**
`date`, `ad_account_id`, `business`, `campaign_id`, `adset_id`, `ad_id`, `spend`, `impressions`, `reach`, `clicks`, `leads`, `created_at`, `updated_at`.

**`meta_ads_historical_budget`**
`snapshot_date`, `ad_account_id`, `business`, `campaign_id`, `campaign_name`, `adset_id`, `adset_name`, `start_time`, `end_time`, `daily_budget`, `lifetime_budget`, `budget_remaining`, `ad_set_budget`, `ad_set_budget_type`, `snapshot_at`.

> Nilai `leads` dihitung dari action type `onsite_conversion.messaging_conversation_started_7d`.

## 4. Jadwal & Eksekusi

- **Schedule:** `0 19 * * *` (UTC) — setara **02:00 WIB** (Asia/Jakarta, UTC+7).
- **Manual trigger:** `workflow_dispatch`.
- **Runner:** `ubuntu-24.04`.
- **Python:** `3.13`.
- **Timeout job:** 60 menit.

Workflow: `.github/workflows/meta_ads_etl.yml`.

Tahapan workflow:

1. Checkout repository
2. Setup Python
3. Install dependencies
4. Autentikasi Google Cloud (`google-github-actions/auth`)
5. Cek koneksi BigQuery (credentials, client, read table, execute query)
6. Jalankan `python src/meta_ads_etl.py`

## 5. Konfigurasi

### Environment Variables

| Variable | Default | Deskripsi |
|----------|---------|-----------|
| `GCP_PROJECT_ID` | `euromedica-495509` | Project ID BigQuery |
| `BQ_DATASET_ID` | `raw` | Dataset tujuan |
| `META_API_VERSION` | `v20.0` | Versi Graph API |
| `INSIGHT_LOOKBACK_DAYS` | `7` | Jumlah hari lookback insights (harus >= 1) |
| `META_ACCESS_TOKEN_ESC_ESL` | — | Token untuk akun ESC & ESL |
| `META_ACCESS_TOKEN_EHL_SKIN_SLIM` | — | Token untuk EHL, SKIN+, SLIM+ |

### GitHub Secrets

| Secret | Kegunaan |
|--------|----------|
| `META_ACCESS_TOKEN_ESC_ESL` | Token Meta API grup ESC/ESL |
| `META_ACCESS_TOKEN_EHL_SKIN_SLIM` | Token Meta API grup EHL/SKIN+/SLIM+ |
| `GCP_SA_KEY` | Service Account key (JSON) untuk BigQuery |

### Parameter Internal (di kode)

- `INSIGHT_END_DATE` = tanggal Jakarta hari ini − 1 hari (H-1).
- `INSIGHT_START_DATE` = `INSIGHT_END_DATE` − (`INSIGHT_LOOKBACK_DAYS` − 1).
- `LIMIT` pagination = 500 baris per halaman.
- Retry Meta API: maksimal 8 percobaan, exponential backoff (maks 60 detik + jitter).
- Kode error yang di-retry: `1, 2, 4, 17, 32, 613`, HTTP `429`, dan HTTP `>= 500`.

## 6. Struktur Repository

```
meta_ads/
├── .github/
│   └── workflows/
│       └── meta_ads_etl.yml     # Definisi workflow GitHub Actions
├── src/
│   └── meta_ads_etl.py          # Script ETL utama (27 section)
├── requirements.txt             # Dependency Python
├── .gitignore
└── README.md
```

Struktur `src/meta_ads_etl.py`:

1. Configuration
2. BigQuery tables
3. Run information (timezone & tanggal)
4. Environment validation
5. Helper functions
6. Meta API request (dengan retry)
7. Pagination
8. Master data extraction
9. Insights extraction
10. Extract all accounts
11. Normalization
12. DataFrame validation
13. Check historical BigQuery keys
14. Recover missing ads
15. API relationship validation
16. BigQuery schemas
17. Load to staging
18. Master & insights MERGE
19. Daily adset budget snapshot
20. Validate adset budget snapshot
21. Production duplicate validation
22. Production relationship validation
23. Staging vs production insights
24. Freshness logging
25. Extraction summary
26. Main execution
27. Entry point

## 7. Langkah Pipeline

Fungsi `main()` menjalankan urutan berikut:

- **A. Environment validation** — memastikan token tersedia, `INSIGHT_LOOKBACK_DAYS >= 1`, dan tidak ada duplikasi account ID.
- **B. Extract all** — untuk setiap akun: campaigns, adsets, ads, lalu insights.
- **C. Normalization** — konversi tipe (timestamp, date, numeric, decimal) secara konsisten.
- **D. Recover missing ads** — sinkronisasi `ad_id` insights yang tidak ada di hasil `/ads`.
- **E. Pre-load validation** — cek primary key dan relasi antar entitas.
- **F. Extraction summary** — log ringkasan per business.
- **G. Load staging** — tulis ke 4 tabel staging dengan `WRITE_TRUNCATE`, lalu verifikasi jumlah baris.
- **H–K. MERGE** — campaigns, adsets, ads, insights ke tabel produksi.
- **L. Budget snapshot** — `MERGE` snapshot harian per adset lalu validasi.
- **M. Post-load validation** — cek duplikat produksi, relasi produksi, dan kecocokan metrik insights.
- **N. Freshness logging** — log min/max date dan total metrik per business.
- **O. Success** — log penyelesaian.

Jika terjadi exception, script mencatat stack trace dan keluar dengan status `1` (workflow dianggap gagal).

## 8. Data Quality & Validasi

Pipeline memiliki beberapa lapis validasi:

1. **Environment validation** — token, parameter, duplikasi account.
2. **DataFrame validation** — tidak boleh kosong, tanpa duplikat, tanpa null/string kosong pada primary key.
3. **API relationship validation** — `adset→campaign`, `ad→adset`, `insight→ad`, dengan fallback ke data historis BigQuery.
4. **Production duplicate validation** — memastikan tidak ada duplikat key di tabel produksi.
5. **Production relationship validation** — memastikan semua insights memiliki campaign, adset, dan ad yang valid.
6. **Budget snapshot validation** — mencocokkan jumlah baris & adset unik antara staging dan snapshot harian.
7. **Insight staging vs production** — memastikan total `spend`, `impressions`, `reach`, `clicks`, `leads` cocok. Perbedaan jumlah baris hanya di-log sebagai peringatan (karena MERGE mempertahankan riwayat).

## 9. Setup & Menjalankan Lokal

### Prasyarat

- Python 3.13 (disarankan, sesuai workflow)
- Akses ke project BigQuery `euromedica-495509` (atau project lain via `GCP_PROJECT_ID`)
- Meta access token yang valid
- Service Account dengan izin BigQuery (`BigQuery Data Editor`, `BigQuery Job User`)

### Langkah

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate

pip install -r requirements.txt
```

Set environment variable:

```bash
export GCP_PROJECT_ID="euromedica-495509"
export BQ_DATASET_ID="raw"
export META_API_VERSION="v20.0"
export INSIGHT_LOOKBACK_DAYS="7"
export META_ACCESS_TOKEN_ESC_ESL="..."
export META_ACCESS_TOKEN_EHL_SKIN_SLIM="..."
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account.json"
```

Jalankan:

```bash
python src/meta_ads_etl.py
```

## 10. Troubleshooting

| Pesan Error | Kemungkinan Penyebab |
|-------------|----------------------|
| `Meta access token not configured: <nama>` | Secret/env token belum diset |
| `INSIGHT_LOOKBACK_DAYS must be >= 1` | Nilai lookback tidak valid |
| `Duplicate ad account IDs in ACCOUNT_MAP` | Account ID ganda di konfigurasi |
| `Meta API request failed: HTTP=... code=...` | Token invalid/expired, izin kurang, atau rate limit |
| `Meta API network failure` | Koneksi/timeout setelah semua retry |
| `<name> extraction returned zero rows` | Tidak ada data dikembalikan (cek akun/token/range) |
| `<name>: invalid or duplicate primary keys` | Duplikat atau key kosong pada hasil extract |
| `<N> ads missing from current Meta, BigQuery and direct lookup` | Ad benar-benar tidak dapat diresolusi |
| `API relationship validation failed` | Ada referensi parent yang tidak ditemukan di API maupun historis |
| `Production duplicate validation failed` | Duplikat key di tabel produksi |
| `Production relationship validation failed` | Insights mengacu ke campaign/adset/ad yang tidak ada |
| `Adset budget snapshot validation failed` | Jumlah baris snapshot tidak sesuai staging |
| `Insight staging vs production metric validation failed` | Total metrik tidak cocok |
| `Staging mismatch ... expected=..., actual=...` | Jumlah baris staging tidak sesuai hasil load |

## 11. Dependencies

Dari `requirements.txt`:

- `pandas>=2.2,<3.0`
- `requests>=2.32,<3.0`
- `google-cloud-bigquery>=3.25,<4.0`
- `google-cloud-bigquery-storage>=2.27,<3.0`
- `pandas-gbq>=0.26.1,<1.0`
- `pyarrow>=17.0,<22.0`
- `db-dtypes>=1.3,<2.0`

---

# English Documentation

## 1. Overview

This repository contains a single ETL pipeline that extracts data from the **Meta Marketing API** and loads it into **Google BigQuery** under the `raw` dataset.

Businesses / ad accounts covered:

| Business | Ad Account ID | Token Group |
|----------|---------------|-------------|
| ESC | `1628780491558772` | `ESC_ESL` |
| ESL | `920425547333015` | `ESC_ESL` |
| EHL | `2157422891666239` | `EHL_SKIN_SLIM` |
| SKIN+ | `442218880261676` | `EHL_SKIN_SLIM` |
| SLIM+ | `1351762923408868` | `EHL_SKIN_SLIM` |

The account mapping is defined in `ACCOUNT_MAP` inside `src/meta_ads_etl.py`.

## 2. Architecture & Data Flow

```
Meta Marketing API
      │
      ▼
  Extract  ──►  Normalize  ──►  Validate  ──►  Load Staging
                                                    │
                                                    ▼
                                             MERGE (BigQuery)
                                                    │
                                                    ▼
                                          Post-load Validation
                                                    │
                                                    ▼
                                          Freshness Logging
```

Core strategy:

- **Master tables** (`campaigns`, `adsets`, `ads`) are loaded with `MERGE`, so existing rows are updated rather than deleted.
- **Insights** use a *rolling lookback* (default 7 days) followed by `MERGE`, to capture attribution changes over the last few days.
- **Budget** is stored as a *daily snapshot* (one row per adset per day) and then `MERGE`d.
- **History is never truncated.** Production tables are never emptied.
- **Missing ad recovery:** if an `ad_id` appears in insights but not in the current `/ads` result, the script checks the historical BigQuery table and then attempts a direct Meta API lookup before declaring failure.

## 3. Destination Tables

Default dataset: `raw` (configurable via `BQ_DATASET_ID`).

| Table | Description | Key |
|-------|-------------|-----|
| `raw.meta_campaigns` | Campaign master | `ad_account_id`, `campaign_id` |
| `raw.meta_adsets` | Adset master + budget | `ad_account_id`, `adset_id` |
| `raw.meta_ads` | Ad master | `ad_account_id`, `ad_id` |
| `raw.meta_ads_insights_daily` | Daily metrics per ad | `date`, `ad_account_id`, `ad_id` |
| `raw.meta_ads_historical_budget` | Daily budget snapshot per adset | `snapshot_date`, `ad_account_id`, `adset_id` |

Staging tables (temporary, truncated each run):

- `_staging_meta_campaigns`
- `_staging_meta_adsets`
- `_staging_meta_ads`
- `_staging_meta_ads_insights_daily`

### Key Columns

**`meta_campaigns`**
`ad_account_id`, `business`, `campaign_id`, `campaign_name`, `status`, `effective_status`, `created_time`, `updated_time`, `etl_loaded_at` (+ `campaign_type` on insert).

**`meta_adsets`**
`ad_account_id`, `business`, `campaign_id`, `adset_id`, `adset_name`, `status`, `effective_status`, `created_time`, `updated_time`, `start_time`, `end_time`, `daily_budget`, `lifetime_budget`, `budget_remaining`, `etl_loaded_at`.

**`meta_ads`**
`ad_account_id`, `business`, `campaign_id`, `adset_id`, `ad_id`, `ad_name`, `status`, `effective_status`, `created_time`, `updated_time`, `etl_loaded_at`.

**`meta_ads_insights_daily`**
`date`, `ad_account_id`, `business`, `campaign_id`, `adset_id`, `ad_id`, `spend`, `impressions`, `reach`, `clicks`, `leads`, `created_at`, `updated_at`.

**`meta_ads_historical_budget`**
`snapshot_date`, `ad_account_id`, `business`, `campaign_id`, `campaign_name`, `adset_id`, `adset_name`, `start_time`, `end_time`, `daily_budget`, `lifetime_budget`, `budget_remaining`, `ad_set_budget`, `ad_set_budget_type`, `snapshot_at`.

> `leads` is derived from the action type `onsite_conversion.messaging_conversation_started_7d`.

## 4. Schedule & Execution

- **Schedule:** `0 19 * * *` (UTC) — equivalent to **02:00 WIB** (Asia/Jakarta, UTC+7).
- **Manual trigger:** `workflow_dispatch`.
- **Runner:** `ubuntu-24.04`.
- **Python:** `3.13`.
- **Job timeout:** 60 minutes.

Workflow: `.github/workflows/meta_ads_etl.yml`.

Workflow steps:

1. Checkout repository
2. Setup Python
3. Install dependencies
4. Authenticate to Google Cloud (`google-github-actions/auth`)
5. Check BigQuery connection (credentials, client, read table, execute query)
6. Run `python src/meta_ads_etl.py`

## 5. Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `GCP_PROJECT_ID` | `euromedica-495509` | BigQuery project ID |
| `BQ_DATASET_ID` | `raw` | Destination dataset |
| `META_API_VERSION` | `v20.0` | Graph API version |
| `INSIGHT_LOOKBACK_DAYS` | `7` | Insight lookback window in days (must be >= 1) |
| `META_ACCESS_TOKEN_ESC_ESL` | — | Token for ESC & ESL accounts |
| `META_ACCESS_TOKEN_EHL_SKIN_SLIM` | — | Token for EHL, SKIN+, SLIM+ |

### GitHub Secrets

| Secret | Purpose |
|--------|---------|
| `META_ACCESS_TOKEN_ESC_ESL` | Meta API token for the ESC/ESL group |
| `META_ACCESS_TOKEN_EHL_SKIN_SLIM` | Meta API token for the EHL/SKIN+/SLIM+ group |
| `GCP_SA_KEY` | Service Account key (JSON) for BigQuery |

### Internal Parameters (in code)

- `INSIGHT_END_DATE` = today's Jakarta date − 1 day (D-1).
- `INSIGHT_START_DATE` = `INSIGHT_END_DATE` − (`INSIGHT_LOOKBACK_DAYS` − 1).
- Pagination `LIMIT` = 500 rows per page.
- Meta API retries: up to 8 attempts, exponential backoff (max 60 seconds + jitter).
- Retryable error codes: `1, 2, 4, 17, 32, 613`, HTTP `429`, and HTTP `>= 500`.

## 6. Repository Structure

```
meta_ads/
├── .github/
│   └── workflows/
│       └── meta_ads_etl.yml     # GitHub Actions workflow definition
├── src/
│   └── meta_ads_etl.py          # Main ETL script (27 sections)
├── requirements.txt             # Python dependencies
├── .gitignore
└── README.md
```

`src/meta_ads_etl.py` layout:

1. Configuration
2. BigQuery tables
3. Run information (timezone & dates)
4. Environment validation
5. Helper functions
6. Meta API request (with retry)
7. Pagination
8. Master data extraction
9. Insights extraction
10. Extract all accounts
11. Normalization
12. DataFrame validation
13. Check historical BigQuery keys
14. Recover missing ads
15. API relationship validation
16. BigQuery schemas
17. Load to staging
18. Master & insights MERGE
19. Daily adset budget snapshot
20. Validate adset budget snapshot
21. Production duplicate validation
22. Production relationship validation
23. Staging vs production insights
24. Freshness logging
25. Extraction summary
26. Main execution
27. Entry point

## 7. Pipeline Steps

`main()` runs the following sequence:

- **A. Environment validation** — ensures tokens exist, `INSIGHT_LOOKBACK_DAYS >= 1`, and no duplicate account IDs.
- **B. Extract all** — per account: campaigns, adsets, ads, then insights.
- **C. Normalization** — consistent type conversion (timestamp, date, numeric, decimal).
- **D. Recover missing ads** — reconciles insight `ad_id`s absent from the current `/ads` result.
- **E. Pre-load validation** — primary key and cross-entity relationship checks.
- **F. Extraction summary** — per-business summary logging.
- **G. Load staging** — write to 4 staging tables with `WRITE_TRUNCATE`, then verify row counts.
- **H–K. MERGE** — campaigns, adsets, ads, insights into production tables.
- **L. Budget snapshot** — `MERGE` the daily per-adset snapshot, then validate.
- **M. Post-load validation** — production duplicates, production relationships, and insight metric reconciliation.
- **N. Freshness logging** — log min/max date and metric totals per business.
- **O. Success** — log completion.

On any exception, the script logs the stack trace and exits with status `1` (the workflow is marked as failed).

## 8. Data Quality & Validation

The pipeline applies multiple validation layers:

1. **Environment validation** — tokens, parameters, duplicate accounts.
2. **DataFrame validation** — non-empty, no duplicates, no null/empty primary keys.
3. **API relationship validation** — `adset→campaign`, `ad→adset`, `insight→ad`, with historical BigQuery fallback.
4. **Production duplicate validation** — ensures no duplicate keys in production tables.
5. **Production relationship validation** — ensures all insights have valid campaign, adset, and ad references.
6. **Budget snapshot validation** — matches row counts & unique adsets between staging and the daily snapshot.
7. **Insight staging vs production** — ensures total `spend`, `impressions`, `reach`, `clicks`, `leads` match. Row-count differences are only logged as a warning (because MERGE preserves history).

## 9. Setup & Local Run

### Prerequisites

- Python 3.13 (recommended, matching the workflow)
- Access to the BigQuery project `euromedica-495509` (or another project via `GCP_PROJECT_ID`)
- A valid Meta access token
- A Service Account with BigQuery permissions (`BigQuery Data Editor`, `BigQuery Job User`)

### Steps

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate

pip install -r requirements.txt
```

Set environment variables:

```bash
export GCP_PROJECT_ID="euromedica-495509"
export BQ_DATASET_ID="raw"
export META_API_VERSION="v20.0"
export INSIGHT_LOOKBACK_DAYS="7"
export META_ACCESS_TOKEN_ESC_ESL="..."
export META_ACCESS_TOKEN_EHL_SKIN_SLIM="..."
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account.json"
```

Run:

```bash
python src/meta_ads_etl.py
```

## 10. Troubleshooting

| Error Message | Likely Cause |
|---------------|--------------|
| `Meta access token not configured: <name>` | Secret/env token not set |
| `INSIGHT_LOOKBACK_DAYS must be >= 1` | Invalid lookback value |
| `Duplicate ad account IDs in ACCOUNT_MAP` | Duplicate account ID in config |
| `Meta API request failed: HTTP=... code=...` | Invalid/expired token, insufficient permission, or rate limit |
| `Meta API network failure` | Connection/timeout after all retries |
| `<name> extraction returned zero rows` | No data returned (check account/token/range) |
| `<name>: invalid or duplicate primary keys` | Duplicate or empty keys in extraction result |
| `<N> ads missing from current Meta, BigQuery and direct lookup` | Ad genuinely cannot be resolved |
| `API relationship validation failed` | A parent reference was not found in the API or history |
| `Production duplicate validation failed` | Duplicate keys in production tables |
| `Production relationship validation failed` | Insights reference a missing campaign/adset/ad |
| `Adset budget snapshot validation failed` | Snapshot row count does not match staging |
| `Insight staging vs production metric validation failed` | Metric totals do not match |
| `Staging mismatch ... expected=..., actual=...` | Staging row count does not match the load result |

## 11. Dependencies

From `requirements.txt`:

- `pandas>=2.2,<3.0`
- `requests>=2.32,<3.0`
- `google-cloud-bigquery>=3.25,<4.0`
- `google-cloud-bigquery-storage>=2.27,<3.0`
- `pandas-gbq>=0.26.1,<1.0`
- `pyarrow>=17.0,<22.0`
- `db-dtypes>=1.3,<2.0`
