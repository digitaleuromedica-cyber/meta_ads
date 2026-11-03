# Meta Ads ETL

Pipeline ETL untuk mengekstrak data kampanye, adset, ad, insights harian, dan snapshot budget dari Meta Marketing API ke Google BigQuery. Dijalankan otomatis setiap hari melalui GitHub Actions.

---

# Dokumentasi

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
- **Concurrency:** run diserialisasi (group `meta-ads-etl`) agar tidak tumpang tindih.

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
| `META_RATE_LIMIT_MAX_RETRIES` | `2` | Jumlah percobaan ulang khusus error code 17 |
| `META_RATE_LIMIT_MAX_SLEEP_SECONDS` | `900` | Batas maksimal jeda (detik) saat kena rate limit |
| `META_REQUEST_PACING_SECONDS` | `1.0` | Jeda antar-request Meta API (detik) |
| `META_USAGE_THRESHOLD_PCT` | `85` | Ambang usage (persen) sebelum throttling |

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
- Retry Meta API transien: maksimal 8 percobaan, exponential backoff (maks 60 detik + jitter).
- Kode error transien yang di-retry: `1, 2, 4, 32, 613`, HTTP `429`, dan HTTP `>= 500`.
- **Error code 17 (user request limit)** ditangani terpisah: maksimal `META_RATE_LIMIT_MAX_RETRIES` percobaan dengan jeda panjang (mengikuti `estimated_time_to_regain_access`, maksimal `META_RATE_LIMIT_MAX_SLEEP_SECONDS`). Jika tetap gagal, pipeline berhenti dengan `MetaUserRateLimitError`.
- **Usage header** (`X-Business-Use-Case-Usage`, `X-App-Usage`, `X-Ad-Account-Usage`) dibaca setiap response dan di-log; request di-throttle saat usage mencapai `META_USAGE_THRESHOLD_PCT`.
- **Pacing** antar-request = `META_REQUEST_PACING_SECONDS` untuk mencegah limit tercapai.
- Workflow memakai `concurrency` group `meta-ads-etl` agar run manual tidak tumpang tindih dengan run terjadwal.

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
| `MetaUserRateLimitError: ... (code=17)` | Kuota user pemilik token habis; tunggu reset atau kurangi pemakaian token |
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
