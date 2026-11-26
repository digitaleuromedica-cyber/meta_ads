"""
Meta Marketing API -> BigQuery Production ETL

Businesses:
- ESC
- ESL
- EHL
- SKIN+
- SLIM+

Destination tables:
- raw.meta_campaigns
- raw.meta_adsets
- raw.meta_ads
- raw.meta_ads_insights_daily
- raw.meta_ads_historical_budget

Strategy:
- Master tables: MERGE
- Insights: rolling lookback + MERGE
- Budgets: daily snapshot + MERGE
- Historical records are preserved
- Production tables are never truncated
- Missing ads are checked against historical BigQuery
  and recovered from Meta API when possible

Rate limiting (prevents code 17 / 4 / 613 / 80000-series errors):
- Usage headers are read on every response (BUC, app, ad account,
  insights throttle) and the script slows down at 75% usage,
  before Meta blocks the token
- BUC estimated_time_to_regain_access is in MINUTES and is
  converted to seconds
- Rate-limit errors get escalating cooldowns (5/10/15/20 min)
  with a total cooldown budget per run, never quick retries
- Insights are pulled with an async report job (much lighter
  on CPU-time quota than synchronous paging)
- Missing-ad recovery looks up ads in batches of 50 IDs per call
  instead of one call per ad
- Short pause between ad accounts that share a token
"""

import json
import logging
import os
import random
import sys
import time

from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from urllib.parse import unquote

import pandas as pd
import requests

from google.cloud import bigquery


# ============================================================
# 1. CONFIGURATION
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("meta_ads_etl")

PROJECT_ID = os.getenv(
    "GCP_PROJECT_ID",
    "euromedica-495509"
)

DATASET_ID = os.getenv(
    "BQ_DATASET_ID",
    "raw"
)

META_API_VERSION = os.getenv(
    "META_API_VERSION",
    "v20.0"
)

INSIGHT_LOOKBACK_DAYS = int(
    os.getenv("INSIGHT_LOOKBACK_DAYS", "7")
)

META_BASE_URL = (
    f"https://graph.facebook.com/{META_API_VERSION}"
)

LEAD_ACTION_TYPE = (
    "onsite_conversion.messaging_conversation_started_7d"
)

# ------------------------------------------------------------
# Rate limiting
# ------------------------------------------------------------

# Short-lived Meta errors: quick exponential backoff is fine.
TRANSIENT_META_CODES = {
    1, 2
}

# Rate-limit errors: retrying quickly only burns more quota,
# so these always get a long cooldown.
#   4      = app request limit
#   17     = user (token owner) request limit
#   32     = page request limit
#   613    = calls within one hour exceeded
#   800xx  = business use case (ads management / insights) limits
RATE_LIMIT_CODES = {
    4, 17, 32, 613,
    80000, 80001, 80002, 80003, 80004, 80005,
    80006, 80008, 80009, 80014
}

USER_REQUEST_LIMIT_CODE = 17

# How many rate-limit cooldowns a single request may take.
RATE_LIMIT_MAX_RETRIES = int(
    os.getenv("META_RATE_LIMIT_MAX_RETRIES", "4")
)

# Escalating cooldowns (seconds) for the 1st, 2nd, 3rd... hit.
RATE_LIMIT_COOLDOWNS = [
    int(value)
    for value in os.getenv(
        "META_RATE_LIMIT_COOLDOWNS",
        "300,600,900,1200"
    ).split(",")
    if value.strip()
] or [900]

RATE_LIMIT_MAX_SLEEP_SECONDS = int(
    os.getenv("META_RATE_LIMIT_MAX_SLEEP_SECONDS", "1800")
)

# Total seconds the whole run may spend in rate-limit cooldowns
# before giving up (keeps the job inside its CI timeout).
RATE_LIMIT_TOTAL_BUDGET_SECONDS = int(
    os.getenv("META_RATE_LIMIT_TOTAL_BUDGET_SECONDS", "3600")
)

REQUEST_PACING_SECONDS = float(
    os.getenv("META_REQUEST_PACING_SECONDS", "1.0")
)

# Start slowing down at this usage %, well before Meta blocks.
USAGE_THRESHOLD_PCT = float(
    os.getenv("META_USAGE_THRESHOLD_PCT", "75")
)

# Proactive throttle scales from MIN (at threshold) to MAX (at 100%).
USAGE_THROTTLE_MIN_SECONDS = float(
    os.getenv("META_USAGE_THROTTLE_MIN_SECONDS", "60")
)

USAGE_THROTTLE_MAX_SECONDS = float(
    os.getenv("META_USAGE_THROTTLE_MAX_SECONDS", "600")
)

# Pause between ad accounts (several accounts share one token).
ACCOUNT_PAUSE_SECONDS = float(
    os.getenv("META_ACCOUNT_PAUSE_SECONDS", "15")
)

# Async insights report jobs
INSIGHTS_ASYNC = (
    os.getenv("META_INSIGHTS_ASYNC", "true").lower()
    in ("1", "true", "yes")
)

ASYNC_POLL_SECONDS = float(
    os.getenv("META_ASYNC_POLL_SECONDS", "20")
)

ASYNC_TIMEOUT_SECONDS = float(
    os.getenv("META_ASYNC_TIMEOUT_SECONDS", "1800")
)

# Max object IDs per ?ids= lookup call (Meta allows 50).
LOOKUP_BATCH_SIZE = 50

USAGE_HEADERS = {
    "X-Business-Use-Case-Usage": "buc",
    "X-App-Usage": "app",
    "X-Ad-Account-Usage": "account",
    "X-FB-Ads-Insights-Throttle": "insights",
}

USAGE_PCT_KEYS = (
    "call_count",
    "total_cputime",
    "total_time",
    "acc_id_util_pct",
    "app_id_util_pct",
)

TOKENS = {
    "ESC_ESL": os.getenv("META_ACCESS_TOKEN_ESC_ESL"),
    "EHL_SKIN_SLIM": os.getenv(
        "META_ACCESS_TOKEN_EHL_SKIN_SLIM"
    )
}

ACCOUNT_MAP = {
    "ESC": {
        "account_id": "1628780491558772",
        "token_group": "ESC_ESL"
    },
    "ESL": {
        "account_id": "920425547333015",
        "token_group": "ESC_ESL"
    },
    "EHL": {
        "account_id": "2157422891666239",
        "token_group": "EHL_SKIN_SLIM"
    },
    "SKIN+": {
        "account_id": "442218880261676",
        "token_group": "EHL_SKIN_SLIM"
    },
    "SLIM+": {
        "account_id": "1351762923408868",
        "token_group": "EHL_SKIN_SLIM"
    }
}


# ============================================================
# 2. BIGQUERY TABLES
# ============================================================

PREFIX = f"{PROJECT_ID}.{DATASET_ID}"

CAMPAIGN_TABLE = f"{PREFIX}.meta_campaigns"
ADSET_TABLE = f"{PREFIX}.meta_adsets"
AD_TABLE = f"{PREFIX}.meta_ads"

INSIGHTS_TABLE = (
    f"{PREFIX}.meta_ads_insights_daily"
)

BUDGET_TABLE = (
    f"{PREFIX}.meta_ads_historical_budget"
)

STAGING_CAMPAIGN_TABLE = (
    f"{PREFIX}._staging_meta_campaigns"
)

STAGING_ADSET_TABLE = (
    f"{PREFIX}._staging_meta_adsets"
)

STAGING_AD_TABLE = (
    f"{PREFIX}._staging_meta_ads"
)

STAGING_INSIGHTS_TABLE = (
    f"{PREFIX}._staging_meta_ads_insights_daily"
)



# ============================================================
# 3. RUN INFORMATION
# ============================================================

from zoneinfo import ZoneInfo

JAKARTA_TIMEZONE = ZoneInfo("Asia/Jakarta")

# Timestamp ETL tetap UTC untuk BigQuery dan audit
RUN_TIMESTAMP = datetime.now(timezone.utc)

# Tanggal operasional menggunakan timezone Jakarta
RUN_DATE_JAKARTA = RUN_TIMESTAMP.astimezone(
    JAKARTA_TIMEZONE
).date()

# Opsi A: ambil data sampai kemarin (H-1)
INSIGHT_END_DATE = (
    RUN_DATE_JAKARTA - timedelta(days=1)
)

# Rolling lookback, default 7 hari termasuk end_date
INSIGHT_START_DATE = (
    INSIGHT_END_DATE
    - timedelta(days=INSIGHT_LOOKBACK_DAYS - 1)
)

logger.info(
    "ETL run UTC: %s | Jakarta date: %s",
    RUN_TIMESTAMP.isoformat(),
    RUN_DATE_JAKARTA
)

logger.info(
    "Insights lookback=%s days | range=%s -> %s",
    INSIGHT_LOOKBACK_DAYS,
    INSIGHT_START_DATE,
    INSIGHT_END_DATE
)

client = bigquery.Client(project=PROJECT_ID)



# ============================================================
# 4. ENVIRONMENT VALIDATION
# ============================================================

def validate_environment():

    for name, token in TOKENS.items():

        if not token:
            raise RuntimeError(
                f"Meta access token not configured: {name}"
            )

    if INSIGHT_LOOKBACK_DAYS < 1:
        raise RuntimeError(
            "INSIGHT_LOOKBACK_DAYS must be >= 1"
        )

    ids = [
        config["account_id"]
        for config in ACCOUNT_MAP.values()
    ]

    if len(ids) != len(set(ids)):
        raise RuntimeError(
            "Duplicate ad account IDs in ACCOUNT_MAP"
        )

    logger.info("Environment validation: PASS")


# ============================================================
# 5. HELPER FUNCTIONS
# ============================================================

def safe_int(value):

    try:
        return int(value)

    except (ValueError, TypeError):
        return 0


def safe_float(value):

    try:
        return float(value)

    except (ValueError, TypeError):
        return 0.0


def to_decimal(value):

    if value is None or pd.isna(value):
        return Decimal("0")

    return Decimal(str(value)).quantize(
        Decimal("0.000001"),
        rounding=ROUND_HALF_UP
    )


def to_nullable_decimal(value):

    if (
        value is None
        or pd.isna(value)
        or str(value).strip() == ""
    ):
        return None

    return to_decimal(value)


def get_action_value(actions, action_type):

    total = sum(
        safe_float(action.get("value", 0))
        for action in (actions or [])
        if action.get("action_type") == action_type
    )

    return int(round(total))


def chunked(items, size):

    for start in range(0, len(items), size):
        yield items[start:start + size]


# ============================================================
# 6. META API REQUEST
# ============================================================

class MetaUserRateLimitError(RuntimeError):
    """
    Meta rate limit still active after all cooldowns
    (code 17 user limit, or app / business use case limits).

    This is an external condition, not an ETL bug. It means the
    token is being used faster than its quota allows, often
    because something else is using the same token at the same
    time (another job, an overlapping run, Ads Manager activity
    by the token owner).
    """


# Total seconds spent in rate-limit cooldowns during this run
_rate_limit_slept_seconds = 0.0

# Log the API access tier warning only once
_access_tier_warned = False


def parse_usage_headers(response):
    """
    Parse Meta API rate-limit usage headers.

    Supported headers:
    - X-Business-Use-Case-Usage  (estimated_time_to_regain_access
                                  is in MINUTES)
    - X-App-Usage
    - X-Ad-Account-Usage         (reset_time_duration is in SECONDS)
    - X-FB-Ads-Insights-Throttle

    Returns the highest usage % seen across all headers, a
    per-header breakdown, the longest time to regain access
    (in seconds) and the API access tier if reported.
    """

    usage = {
        "peak_pct": 0.0,
        "details": {},
        "regain_seconds": 0.0,
        "access_tier": None,
        "sources": [],
    }

    for header, short_name in USAGE_HEADERS.items():

        raw = response.headers.get(header)

        if not raw:
            continue

        try:
            data = json.loads(unquote(raw))

        except (ValueError, TypeError):
            logger.debug(
                "Unable to parse usage header %s",
                header
            )
            continue

        entries = []

        if isinstance(data, dict):

            if any(key in data for key in USAGE_PCT_KEYS):
                entries.append(data)

            else:
                # BUC format: {"<account_id>": [ {...}, ... ]}
                for value in data.values():

                    if isinstance(value, list):
                        entries.extend(
                            item
                            for item in value
                            if isinstance(item, dict)
                        )

                    elif isinstance(value, dict):
                        entries.append(value)

        for entry in entries:

            for metric in USAGE_PCT_KEYS:

                if metric not in entry:
                    continue

                value = safe_float(entry.get(metric))

                key = f"{short_name}.{metric}"

                usage["details"][key] = max(
                    usage["details"].get(key, 0.0),
                    value
                )

                usage["peak_pct"] = max(
                    usage["peak_pct"],
                    value
                )

            # BUC reports this in MINUTES
            regain_seconds = (
                safe_float(
                    entry.get("estimated_time_to_regain_access")
                )
                * 60
            )

            # Ad account usage reports this in SECONDS
            reset_seconds = safe_float(
                entry.get("reset_time_duration")
            )

            usage["regain_seconds"] = max(
                usage["regain_seconds"],
                regain_seconds,
                reset_seconds
            )

            tier = entry.get("ads_api_access_tier")

            if tier:
                usage["access_tier"] = tier

        usage["sources"].append(short_name)

    return usage


def log_usage(usage, force=False):

    global _access_tier_warned

    if not usage["sources"]:
        return

    tier = usage.get("access_tier") or ""

    if "development" in tier.lower() and not _access_tier_warned:

        logger.warning(
            "Meta app is on '%s' for the Marketing API. "
            "Its rate limits are very low; request Ads "
            "Management Standard Access to raise them.",
            tier
        )

        _access_tier_warned = True

    level = (
        logging.INFO
        if force or usage["peak_pct"] >= 50
        else logging.DEBUG
    )

    logger.log(
        level,
        "Meta API usage | peak=%.1f%% | regain_access=%.0fs | %s",
        usage["peak_pct"],
        usage["regain_seconds"],
        ", ".join(
            f"{key}={value:.1f}%"
            for key, value in sorted(usage["details"].items())
        )
    )


def throttle_from_usage(usage):
    """
    Sleep before the next request when usage is near the limit.

    Prevents code 17 proactively by slowing down while there is
    still headroom. The wait scales from
    USAGE_THROTTLE_MIN_SECONDS at the threshold to
    USAGE_THROTTLE_MAX_SECONDS at 100%, or uses Meta's own
    regain-access estimate when it gives one.
    """

    if not usage["sources"]:
        return

    log_usage(usage)

    peak = usage["peak_pct"]

    if peak < USAGE_THRESHOLD_PCT:
        return

    if usage["regain_seconds"] > 0:

        wait = usage["regain_seconds"]

    else:

        span = max(100.0 - USAGE_THRESHOLD_PCT, 1.0)

        fraction = min(
            (peak - USAGE_THRESHOLD_PCT) / span,
            1.0
        )

        wait = (
            USAGE_THROTTLE_MIN_SECONDS
            + fraction
            * (
                USAGE_THROTTLE_MAX_SECONDS
                - USAGE_THROTTLE_MIN_SECONDS
            )
        )

    wait = min(
        wait,
        float(RATE_LIMIT_MAX_SLEEP_SECONDS)
    )

    logger.warning(
        "Meta API usage at %.1f%% (threshold %.0f%%). "
        "Throttling for %.0fs before the next call",
        peak,
        USAGE_THRESHOLD_PCT,
        wait
    )

    time.sleep(wait)


def rate_limit_cooldown(attempt, usage):
    """
    Cooldown for the Nth rate-limit hit on one request:
    the escalating schedule or Meta's estimate, whichever
    is longer, capped, plus jitter.
    """

    index = min(
        attempt - 1,
        len(RATE_LIMIT_COOLDOWNS) - 1
    )

    wait = max(
        float(usage["regain_seconds"]),
        float(RATE_LIMIT_COOLDOWNS[index])
    )

    wait = min(
        wait,
        float(RATE_LIMIT_MAX_SLEEP_SECONDS)
    )

    return wait + random.uniform(0, 15)


def rate_limit_sleep(wait, detail):
    """
    Sleep for a rate-limit cooldown while enforcing the total
    cooldown budget for the whole run.
    """

    global _rate_limit_slept_seconds

    remaining = (
        RATE_LIMIT_TOTAL_BUDGET_SECONDS
        - _rate_limit_slept_seconds
    )

    if remaining <= 0:

        raise MetaUserRateLimitError(
            "Meta rate limit still active and the run's "
            "cooldown budget is used up "
            f"({RATE_LIMIT_TOTAL_BUDGET_SECONDS}s). "
            "Check whether another job or person is using "
            f"the same token. | {detail}"
        )

    wait = min(wait, remaining)

    time.sleep(wait)

    _rate_limit_slept_seconds += wait


def meta_request(
    method,
    url,
    access_token,
    params=None,
    max_retries=8
):

    request_params = dict(params or {})

    # paging.next may already contain access_token
    if "access_token=" not in url:
        request_params["access_token"] = access_token

    transient_attempts = 0
    rate_limit_attempts = 0

    while True:

        detail = None

        try:

            if method == "POST":

                response = requests.post(
                    url,
                    data=request_params,
                    timeout=90
                )

            else:

                response = requests.get(
                    url,
                    params=request_params,
                    timeout=90
                )

            usage = parse_usage_headers(response)

            try:
                payload = response.json()

            except ValueError:
                payload = None

            error = (
                payload.get("error")
                if isinstance(payload, dict)
                else None
            )

            if response.ok and not error:

                if not isinstance(payload, dict):
                    raise RuntimeError(
                        "Meta API returned invalid JSON structure"
                    )

                throttle_from_usage(usage)

                if REQUEST_PACING_SECONDS > 0:
                    time.sleep(REQUEST_PACING_SECONDS)

                return payload

            error = error or {}

            code = error.get("code")

            message = error.get(
                "message",
                response.text[:500]
            )

            detail = (
                f"HTTP={response.status_code} | "
                f"code={code} | "
                f"subcode={error.get('error_subcode')} | "
                f"message={message}"
            )

            # ------------------------------------------------
            # Rate limits: long cooldown, never a quick retry
            # ------------------------------------------------

            if (
                code in RATE_LIMIT_CODES
                or response.status_code == 429
            ):

                rate_limit_attempts += 1

                log_usage(usage, force=True)

                if rate_limit_attempts > RATE_LIMIT_MAX_RETRIES:

                    owner_note = (
                        "The access token owner has exhausted "
                        "its API quota. "
                        if code == USER_REQUEST_LIMIT_CODE
                        else ""
                    )

                    raise MetaUserRateLimitError(
                        "Meta rate limit still active after "
                        f"{RATE_LIMIT_MAX_RETRIES} cooldowns. "
                        f"{owner_note}"
                        f"cooldown_used="
                        f"{_rate_limit_slept_seconds:.0f}s | "
                        f"{detail}"
                    )

                wait = rate_limit_cooldown(
                    rate_limit_attempts,
                    usage
                )

                logger.warning(
                    "Meta rate limit | cooldown %s/%s for %.0fs "
                    "(run total so far %.0fs of %ss) | %s",
                    rate_limit_attempts,
                    RATE_LIMIT_MAX_RETRIES,
                    wait,
                    _rate_limit_slept_seconds,
                    RATE_LIMIT_TOTAL_BUDGET_SECONDS,
                    detail
                )

                rate_limit_sleep(wait, detail)

                continue

            # ------------------------------------------------
            # Transient errors: short exponential backoff
            # ------------------------------------------------

            retryable = (
                response.status_code >= 500
                or code in TRANSIENT_META_CODES
                or error.get("is_transient") is True
            )

            if not retryable:
                raise RuntimeError(
                    f"Meta API request failed: {detail}"
                )

        except (
            requests.ConnectionError,
            requests.Timeout
        ) as exc:

            detail = f"network error: {exc}"

        transient_attempts += 1

        if transient_attempts >= max_retries:
            raise RuntimeError(
                "Meta API request failed after "
                f"{transient_attempts} attempts: {detail}"
            )

        wait = (
            min(2 ** transient_attempts, 60)
            + random.uniform(0, 1)
        )

        logger.warning(
            "Retrying Meta API (%s/%s) "
            "after %.1fs: %s",
            transient_attempts,
            max_retries,
            wait,
            detail
        )

        time.sleep(wait)


def meta_get(
    url,
    access_token,
    params=None,
    max_retries=8
):

    return meta_request(
        "GET",
        url,
        access_token,
        params,
        max_retries
    )


def meta_post(
    url,
    access_token,
    params=None,
    max_retries=8
):

    return meta_request(
        "POST",
        url,
        access_token,
        params,
        max_retries
    )


def fetch_objects_by_ids(
    ids,
    access_token,
    fields
):
    """
    Look up many Graph objects with one call per 50 IDs
    (GET /?ids=a,b,c) instead of one call per object.

    If a batch fails (one inaccessible ID fails the whole
    batch), that batch falls back to single lookups.
    Rate-limit errors are never swallowed.

    Returns {object_id: object_dict} for the IDs found.
    """

    results = {}

    for chunk in chunked(list(ids), LOOKUP_BATCH_SIZE):

        try:

            payload = meta_get(
                f"{META_BASE_URL}/",
                access_token,
                {
                    "ids": ",".join(chunk),
                    "fields": fields
                }
            )

            for object_id in chunk:

                obj = payload.get(object_id)

                if isinstance(obj, dict):
                    results[object_id] = obj

        except MetaUserRateLimitError:
            raise

        except Exception as exc:

            logger.warning(
                "Batch lookup failed for %s IDs, falling back "
                "to single lookups: %s",
                len(chunk),
                exc
            )

            for object_id in chunk:

                try:

                    results[object_id] = meta_get(
                        f"{META_BASE_URL}/{object_id}",
                        access_token,
                        {"fields": fields}
                    )

                except MetaUserRateLimitError:
                    raise

                except Exception as single_exc:

                    logger.warning(
                        "Single lookup failed | id=%s | %s",
                        object_id,
                        single_exc
                    )

    return results


# ============================================================
# 7. PAGINATION
# ============================================================

def fetch_paginated(
    url,
    access_token,
    params=None
):

    output = []
    page = 1

    payload = meta_get(
        url,
        access_token,
        params
    )

    while True:

        data = payload.get("data", [])

        if not isinstance(data, list):
            raise RuntimeError(
                "Meta API returned invalid data list "
                f"on page {page}"
            )

        output.extend(data)

        logger.info(
            "Page %s: %s rows",
            page,
            len(data)
        )

        next_url = (
            payload.get("paging") or {}
        ).get("next")

        if not next_url:
            return output

        payload = meta_get(
            next_url,
            access_token
        )

        page += 1


# ============================================================
# 8. MASTER DATA EXTRACTION
# ============================================================

MASTER_FIELDS = {
    "campaigns": [
        "id",
        "name",
        "status",
        "effective_status",
        "created_time",
        "updated_time"
    ],
    "adsets": [
        "id",
        "name",
        "campaign_id",
        "status",
        "effective_status",
        "created_time",
        "updated_time",
        "start_time",
        "end_time",
        "daily_budget",
        "lifetime_budget",
        "budget_remaining"
    ],
    "ads": [
        "id",
        "name",
        "campaign_id",
        "adset_id",
        "status",
        "effective_status",
        "created_time",
        "updated_time"
    ]
}


def extract_master(
    kind,
    business,
    account_id,
    token
):

    logger.info(
        "Extracting %s - %s",
        kind,
        business
    )

    rows = fetch_paginated(
        f"{META_BASE_URL}/act_{account_id}/{kind}",
        token,
        {
            "fields": ",".join(MASTER_FIELDS[kind]),
            "limit": 500
        }
    )

    output = []

    id_column = {
        "campaigns": "campaign_id",
        "adsets": "adset_id",
        "ads": "ad_id"
    }[kind]

    name_column = {
        "campaigns": "campaign_name",
        "adsets": "adset_name",
        "ads": "ad_name"
    }[kind]

    for row in rows:

        if not row.get("id"):
            continue

        item = {
            "ad_account_id": str(account_id),
            "business": business,
            id_column: str(row["id"]),
            name_column: row.get("name"),
            "status": row.get("status"),
            "effective_status": row.get(
                "effective_status"
            ),
            "created_time": row.get("created_time"),
            "updated_time": row.get("updated_time"),
            "etl_loaded_at": RUN_TIMESTAMP
        }

        if kind in ("adsets", "ads"):

            item["campaign_id"] = (
                str(row["campaign_id"])
                if row.get("campaign_id") is not None
                else None
            )

        if kind == "ads":

            item["adset_id"] = (
                str(row["adset_id"])
                if row.get("adset_id") is not None
                else None
            )

        if kind == "adsets":

            for col in (
                "start_time",
                "end_time",
                "daily_budget",
                "lifetime_budget",
                "budget_remaining"
            ):
                item[col] = row.get(col)

        output.append(item)

    logger.info(
        "%s %s extracted: %s",
        business,
        kind,
        len(output)
    )

    return output


# ============================================================
# 9. INSIGHTS EXTRACTION
# ============================================================

def run_async_insights(
    business,
    account_id,
    token,
    params
):
    """
    Pull insights with an async report job:
    1. POST /act_<id>/insights -> report_run_id
    2. Poll /<report_run_id> until the job completes
    3. Page through /<report_run_id>/insights

    Async jobs are far lighter on the CPU-time part of the
    rate-limit score than large synchronous insights queries.
    """

    payload = meta_post(
        f"{META_BASE_URL}/act_{account_id}/insights",
        token,
        params
    )

    report_run_id = payload.get("report_run_id")

    if not report_run_id:
        raise RuntimeError(
            "Async insights job did not return "
            f"report_run_id: {payload}"
        )

    logger.info(
        "Async insights job started | business=%s | "
        "report_run_id=%s",
        business,
        report_run_id
    )

    deadline = time.monotonic() + ASYNC_TIMEOUT_SECONDS

    while True:

        status = meta_get(
            f"{META_BASE_URL}/{report_run_id}",
            token,
            {
                "fields": (
                    "async_status,async_percent_completion"
                )
            }
        )

        job_status = status.get("async_status")

        percent = safe_int(
            status.get("async_percent_completion")
        )

        logger.info(
            "Async insights job | business=%s | status=%s | %s%%",
            business,
            job_status,
            percent
        )

        if job_status == "Job Completed" and percent >= 100:
            break

        if job_status in ("Job Failed", "Job Skipped"):
            raise RuntimeError(
                f"Async insights job {report_run_id} "
                f"ended with status '{job_status}'"
            )

        if time.monotonic() > deadline:
            raise RuntimeError(
                f"Async insights job {report_run_id} did not "
                f"finish within {ASYNC_TIMEOUT_SECONDS:.0f}s"
            )

        time.sleep(ASYNC_POLL_SECONDS)

    return fetch_paginated(
        f"{META_BASE_URL}/{report_run_id}/insights",
        token,
        {"limit": 500}
    )


def extract_insights(
    business,
    account_id,
    token
):

    logger.info(
        "Extracting insights - %s (%s -> %s)",
        business,
        INSIGHT_START_DATE,
        INSIGHT_END_DATE
    )

    fields = [
        "account_id",
        "campaign_id",
        "adset_id",
        "ad_id",
        "impressions",
        "reach",
        "clicks",
        "spend",
        "actions",
        "date_start"
    ]

    params = {
        "level": "ad",
        "fields": ",".join(fields),
        "time_range": json.dumps({
            "since": str(INSIGHT_START_DATE),
            "until": str(INSIGHT_END_DATE)
        }),
        "time_increment": 1
    }

    rows = None

    if INSIGHTS_ASYNC:

        try:

            rows = run_async_insights(
                business,
                account_id,
                token,
                params
            )

        except MetaUserRateLimitError:
            raise

        except RuntimeError as exc:

            logger.warning(
                "Async insights failed for %s, falling back "
                "to synchronous request: %s",
                business,
                exc
            )

    if rows is None:

        rows = fetch_paginated(
            f"{META_BASE_URL}/act_{account_id}/insights",
            token,
            {**params, "limit": 500}
        )

    output = []

    for row in rows:

        if not row.get("ad_id"):
            continue

        output.append({
            "date": row.get("date_start"),
            "ad_account_id": str(
                row.get("account_id", account_id)
            ),
            "business": business,

            "campaign_id": (
                str(row.get("campaign_id"))
                if row.get("campaign_id") is not None
                else None
            ),

            "adset_id": (
                str(row.get("adset_id"))
                if row.get("adset_id") is not None
                else None
            ),

            "ad_id": str(row["ad_id"]),

            "spend": safe_float(
                row.get("spend", 0)
            ),

            "impressions": safe_int(
                row.get("impressions", 0)
            ),

            "reach": safe_int(
                row.get("reach", 0)
            ),

            "clicks": safe_int(
                row.get("clicks", 0)
            ),

            "leads": get_action_value(
                row.get("actions", []),
                LEAD_ACTION_TYPE
            ),

            "created_at": RUN_TIMESTAMP,
            "updated_at": RUN_TIMESTAMP
        })

    logger.info(
        "%s insights extracted: %s",
        business,
        len(output)
    )

    return output


# ============================================================
# 10. EXTRACT ALL ACCOUNTS
# ============================================================

def extract_all():

    data = {
        "campaigns": [],
        "adsets": [],
        "ads": [],
        "insights": []
    }

    for index, (business, config) in enumerate(
        ACCOUNT_MAP.items()
    ):

        # Spread calls out; several accounts share one token
        if index > 0 and ACCOUNT_PAUSE_SECONDS > 0:

            logger.info(
                "Pausing %.0fs before next account",
                ACCOUNT_PAUSE_SECONDS
            )

            time.sleep(ACCOUNT_PAUSE_SECONDS)

        account_id = config["account_id"]

        token = TOKENS[
            config["token_group"]
        ]

        logger.info(
            "ACCOUNT START | business=%s | account_id=%s",
            business,
            account_id
        )

        for kind in (
            "campaigns",
            "adsets",
            "ads"
        ):

            data[kind].extend(
                extract_master(
                    kind,
                    business,
                    account_id,
                    token
                )
            )

        data["insights"].extend(
            extract_insights(
                business,
                account_id,
                token
            )
        )

        logger.info(
            "ACCOUNT COMPLETE | %s",
            business
        )

    return tuple(
        pd.DataFrame(data[k])
        for k in (
            "campaigns",
            "adsets",
            "ads",
            "insights"
        )
    )


# ============================================================
# 11. NORMALIZATION
# ============================================================

def normalize_master(df):

    for col in (
        "created_time",
        "updated_time",
        "etl_loaded_at"
    ):

        df[col] = pd.to_datetime(
            df[col],
            utc=True,
            errors="coerce"
        )

    return df


def normalize_adsets(df):

    for col in (
        "created_time",
        "updated_time",
        "start_time",
        "end_time",
        "etl_loaded_at"
    ):

        df[col] = pd.to_datetime(
            df[col],
            utc=True,
            errors="coerce"
        )

    for col in (
        "daily_budget",
        "lifetime_budget",
        "budget_remaining"
    ):

        df[col] = df[col].apply(
            to_nullable_decimal
        )

    return df


def normalize_insights(df):

    df["date"] = pd.to_datetime(
        df["date"],
        errors="raise"
    ).dt.date

    for col in (
        "ad_account_id",
        "business",
        "campaign_id",
        "adset_id",
        "ad_id"
    ):

        df[col] = df[col].astype("string")

    for col in (
        "impressions",
        "reach",
        "clicks",
        "leads"
    ):

        df[col] = pd.to_numeric(
            df[col],
            errors="raise"
        ).astype("int64")

    df["spend"] = df["spend"].apply(
        to_decimal
    )

    for col in (
        "created_at",
        "updated_at"
    ):

        df[col] = pd.to_datetime(
            df[col],
            utc=True,
            errors="raise"
        )

    return df


# ============================================================
# 12. DATAFRAME VALIDATION
# ============================================================

def validate_dataframe(
    name,
    df,
    keys
):

    if df.empty:
        raise RuntimeError(
            f"{name} extraction returned zero rows"
        )

    duplicate_count = int(
        df.duplicated(
            subset=keys
        ).sum()
    )

    null_count = int(
        df[keys].isna().any(axis=1).sum()
    )

    empty_count = sum(
        int(
            df[k]
            .fillna("")
            .astype(str)
            .str.strip()
            .eq("")
            .sum()
        )
        for k in keys
        if pd.api.types.is_string_dtype(df[k])
    )

    logger.info(
        "%s validation | rows=%s | "
        "duplicates=%s | null_keys=%s | empty_keys=%s",
        name,
        len(df),
        duplicate_count,
        null_count,
        empty_count
    )

    if (
        duplicate_count
        or null_count
        or empty_count
    ):
        raise RuntimeError(
            f"{name}: invalid or duplicate primary keys"
        )


# ============================================================
# 13. CHECK HISTORICAL BIGQUERY KEYS
# ============================================================

def get_existing_production_keys(
    table_id,
    key_column,
    candidates
):
    """
    Check whether missing parent objects already exist
    in the historical BigQuery master table.
    """

    if key_column not in {
        "campaign_id",
        "adset_id",
        "ad_id"
    }:
        raise ValueError(
            f"Unsupported key column: {key_column}"
        )

    if candidates.empty:
        return set()

    accounts = sorted(
        candidates["ad_account_id"]
        .dropna()
        .astype(str)
        .unique()
        .tolist()
    )

    ids = sorted(
        candidates[key_column]
        .dropna()
        .astype(str)
        .unique()
        .tolist()
    )

    if not accounts or not ids:
        return set()

    query = f"""
        SELECT DISTINCT
            ad_account_id,
            `{key_column}` AS object_id

        FROM `{table_id}`

        WHERE ad_account_id IN UNNEST(@accounts)
          AND `{key_column}` IN UNNEST(@ids)
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ArrayQueryParameter(
                "accounts",
                "STRING",
                accounts
            ),
            bigquery.ArrayQueryParameter(
                "ids",
                "STRING",
                ids
            )
        ]
    )

    rows = client.query(
        query,
        job_config=job_config
    ).result()

    return {
        (
            str(row["ad_account_id"]),
            str(row["object_id"])
        )
        for row in rows
    }


# ============================================================
# 14. RECOVER MISSING ADS
# ============================================================

AD_LOOKUP_FIELDS = ",".join([
    "id",
    "account_id",
    "name",
    "campaign_id",
    "adset_id",
    "status",
    "effective_status",
    "created_time",
    "updated_time"
])


def recover_missing_ads(
    ads,
    insights
):
    """
    Resolve insight ad IDs missing from current Meta /ads.

    1. Check current extracted ads.
    2. Check historical BigQuery ads.
    3. Look up the rest from Meta in batches of 50 IDs per call.
    4. Fail with detailed IDs if still unresolved.

    Insight rows are never deleted.
    """

    keys = ads[
        ["ad_account_id", "ad_id"]
    ].drop_duplicates()

    checked = insights.merge(
        keys,
        how="left",
        on=["ad_account_id", "ad_id"],
        indicator=True
    )

    missing = checked.loc[
        checked["_merge"] == "left_only"
    ].drop(columns="_merge")

    if missing.empty:
        return ads

    unique_missing = missing.drop_duplicates(
        subset=[
            "ad_account_id",
            "ad_id"
        ]
    )

    historical = get_existing_production_keys(
        AD_TABLE,
        "ad_id",
        unique_missing[
            ["ad_account_id", "ad_id"]
        ]
    )

    logger.warning(
        "Insights missing current ads: "
        "rows=%s | unique_ads=%s | in_history=%s",
        len(missing),
        len(unique_missing),
        len(historical)
    )

    # --------------------------------------------------------
    # Collect ads that need a Meta lookup, grouped by token
    # --------------------------------------------------------

    to_lookup = []

    ids_by_token = {}

    for row in unique_missing.to_dict("records"):

        account_id = str(
            row["ad_account_id"]
        )

        ad_id = str(
            row["ad_id"]
        )

        business = row["business"]

        # Already exists in historical BigQuery
        if (account_id, ad_id) in historical:
            continue

        config = ACCOUNT_MAP.get(business)

        if (
            not config
            or config["account_id"] != account_id
        ):
            raise RuntimeError(
                "Unknown account for missing ad: "
                f"{business}/{account_id}/{ad_id}"
            )

        to_lookup.append(row)

        ids_by_token.setdefault(
            config["token_group"],
            set()
        ).add(ad_id)

    # --------------------------------------------------------
    # Batched Meta lookups (50 IDs per call)
    # --------------------------------------------------------

    details = {}

    for token_group, ad_ids in ids_by_token.items():

        logger.info(
            "Looking up %s missing ads from Meta | "
            "token_group=%s | calls=%s",
            len(ad_ids),
            token_group,
            -(-len(ad_ids) // LOOKUP_BATCH_SIZE)
        )

        details.update(
            fetch_objects_by_ids(
                sorted(ad_ids),
                TOKENS[token_group],
                AD_LOOKUP_FIELDS
            )
        )

    recovered = []
    unresolved = []

    for row in to_lookup:

        account_id = str(
            row["ad_account_id"]
        )

        ad_id = str(
            row["ad_id"]
        )

        business = row["business"]

        detail = details.get(ad_id)

        if detail is None:

            logger.warning(
                "Cannot recover ad | "
                "business=%s | account=%s | ad_id=%s",
                business,
                account_id,
                ad_id
            )

            unresolved.append(
                (business, account_id, ad_id)
            )

            continue

        # Validate recovered object
        if (
            not isinstance(detail, dict)
            or str(detail.get("id")) != ad_id
        ):
            raise RuntimeError(
                "Meta returned incorrect ad detail: "
                f"{ad_id}"
            )

        returned_account = detail.get(
            "account_id"
        )

        if (
            returned_account is not None
            and str(returned_account) != account_id
        ):
            raise RuntimeError(
                "Recovered ad belongs to another account: "
                f"{ad_id}"
            )

        campaign_id = (
            detail.get("campaign_id")
            or row.get("campaign_id")
        )

        adset_id = (
            detail.get("adset_id")
            or row.get("adset_id")
        )

        # Validate campaign/adset relationships
        for field, parent in (
            ("campaign_id", campaign_id),
            ("adset_id", adset_id)
        ):

            if (
                parent is not None
                and row.get(field) is not None
                and str(parent) != str(row[field])
            ):
                raise RuntimeError(
                    f"Conflicting {field} "
                    f"for recovered ad {ad_id}"
                )

        if (
            campaign_id is None
            or adset_id is None
        ):

            unresolved.append(
                (business, account_id, ad_id)
            )

            continue

        recovered.append({
            "ad_account_id": account_id,
            "business": business,
            "campaign_id": str(campaign_id),
            "adset_id": str(adset_id),
            "ad_id": ad_id,
            "ad_name": detail.get("name"),
            "status": detail.get("status"),
            "effective_status": detail.get(
                "effective_status"
            ),
            "created_time": detail.get(
                "created_time"
            ),
            "updated_time": detail.get(
                "updated_time"
            ),
            "etl_loaded_at": RUN_TIMESTAMP
        })

        logger.info(
            "Recovered ad | business=%s | ad_id=%s",
            business,
            ad_id
        )

    # Fail safely if unresolved objects remain
    if unresolved:

        logger.error(
            "Unresolved ads "
            "(business, account, ad_id): %s",
            unresolved
        )

        raise RuntimeError(
            f"{len(unresolved)} ads missing from "
            "current Meta, BigQuery and direct lookup"
        )

    # Add recovered ads to extracted DataFrame
    if recovered:

        recovered_df = normalize_master(
            pd.DataFrame(recovered)
        )

        ads = pd.concat(
            [ads, recovered_df],
            ignore_index=True
        )

    logger.info(
        "Ad reconciliation PASS | "
        "recovered=%s | in_history=%s",
        len(recovered),
        len(historical)
    )

    return ads


# ============================================================
# 15. API RELATIONSHIP VALIDATION
# ============================================================

def validate_api_relationships(
    campaigns,
    adsets,
    ads,
    insights
):

    checks = [
        (
            "adset->campaign",
            adsets,
            campaigns,
            ["ad_account_id", "campaign_id"],
            CAMPAIGN_TABLE,
            "campaign_id"
        ),
        (
            "ad->adset",
            ads,
            adsets,
            ["ad_account_id", "adset_id"],
            ADSET_TABLE,
            "adset_id"
        ),
        (
            "insight->ad",
            insights,
            ads,
            ["ad_account_id", "ad_id"],
            AD_TABLE,
            "ad_id"
        )
    ]

    total_unresolved = 0

    for (
        label,
        children,
        parents,
        columns,
        table_id,
        key_column
    ) in checks:

        checked = children.merge(
            parents[columns].drop_duplicates(),
            how="left",
            on=columns,
            indicator=True
        )

        missing = checked.loc[
            checked["_merge"] == "left_only"
        ].drop(columns="_merge")

        # Check historical BigQuery parent records
        historical = get_existing_production_keys(
            table_id,
            key_column,
            missing[columns]
        )

        unresolved = missing.loc[
            [
                (
                    str(row["ad_account_id"]),
                    str(row[key_column])
                ) not in historical

                for row in missing.to_dict("records")
            ]
        ]

        logger.info(
            "API relationship %s | "
            "missing_current=%s | "
            "in_history=%s | unresolved=%s",
            label,
            len(missing),
            len(missing) - len(unresolved),
            len(unresolved)
        )

        if not unresolved.empty:

            total_unresolved += len(unresolved)

            logger.error(
                "Unresolved %s keys: %s",
                label,
                unresolved[columns]
                .drop_duplicates()
                .head(20)
                .to_dict("records")
            )

    if total_unresolved:

        raise RuntimeError(
            "API relationship validation failed: "
            f"{total_unresolved} unresolved references"
        )


# ============================================================
# 16. BIGQUERY SCHEMAS
# ============================================================

def make_schema(
    columns,
    required=()
):

    return [
        bigquery.SchemaField(
            name,
            dtype,
            mode=(
                "REQUIRED"
                if name in required
                else "NULLABLE"
            )
        )
        for name, dtype in columns
    ]


CAMPAIGN_SCHEMA = make_schema(
    [
        ("ad_account_id", "STRING"),
        ("business", "STRING"),
        ("campaign_id", "STRING"),
        ("campaign_name", "STRING"),
        ("status", "STRING"),
        ("effective_status", "STRING"),
        ("created_time", "TIMESTAMP"),
        ("updated_time", "TIMESTAMP"),
        ("etl_loaded_at", "TIMESTAMP")
    ],
    required=(
        "ad_account_id",
        "campaign_id"
    )
)


ADSET_SCHEMA = make_schema(
    [
        ("ad_account_id", "STRING"),
        ("business", "STRING"),
        ("campaign_id", "STRING"),
        ("adset_id", "STRING"),
        ("adset_name", "STRING"),
        ("status", "STRING"),
        ("effective_status", "STRING"),
        ("created_time", "TIMESTAMP"),
        ("updated_time", "TIMESTAMP"),
        ("start_time", "TIMESTAMP"),
        ("end_time", "TIMESTAMP"),
        ("daily_budget", "NUMERIC"),
        ("lifetime_budget", "NUMERIC"),
        ("budget_remaining", "NUMERIC"),
        ("etl_loaded_at", "TIMESTAMP")
    ],
    required=(
        "ad_account_id",
        "adset_id"
    )
)


AD_SCHEMA = make_schema(
    [
        ("ad_account_id", "STRING"),
        ("business", "STRING"),
        ("campaign_id", "STRING"),
        ("adset_id", "STRING"),
        ("ad_id", "STRING"),
        ("ad_name", "STRING"),
        ("status", "STRING"),
        ("effective_status", "STRING"),
        ("created_time", "TIMESTAMP"),
        ("updated_time", "TIMESTAMP"),
        ("etl_loaded_at", "TIMESTAMP")
    ],
    required=(
        "ad_account_id",
        "ad_id"
    )
)


INSIGHT_SCHEMA = make_schema(
    [
        ("date", "DATE"),
        ("ad_account_id", "STRING"),
        ("business", "STRING"),
        ("campaign_id", "STRING"),
        ("adset_id", "STRING"),
        ("ad_id", "STRING"),
        ("spend", "NUMERIC"),
        ("impressions", "INTEGER"),
        ("reach", "INTEGER"),
        ("clicks", "INTEGER"),
        ("leads", "INTEGER"),
        ("created_at", "TIMESTAMP"),
        ("updated_at", "TIMESTAMP")
    ],
    required=(
        "date",
        "ad_account_id",
        "ad_id"
    )
)


# ============================================================
# 17. LOAD TO STAGING
# ============================================================

def load_staging(
    df,
    table_id,
    schema
):

    logger.info(
        "Loading staging %s | rows=%s",
        table_id,
        len(df)
    )

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE
        )
    )

    job = client.load_table_from_dataframe(
        df,
        table_id,
        job_config=job_config
    )

    job.result()

    actual = client.get_table(
        table_id
    ).num_rows

    if actual != len(df):

        raise RuntimeError(
            f"Staging mismatch {table_id}: "
            f"expected={len(df)}, actual={actual}"
        )

    logger.info(
        "Staging PASS | %s | rows=%s",
        table_id,
        actual
    )


# ============================================================
# 18. MASTER & INSIGHTS MERGE
# ============================================================

def merge_master(
    table_id,
    staging_id,
    schema,
    key_columns,
    insert_extra=None,
    skip_update=()
):
    """
    Generic BigQuery MERGE.

    Existing rows are updated.
    New rows are inserted.
    Production tables are never truncated.
    """

    columns = [
        field.name
        for field in schema
    ]

    update_columns = [
        col
        for col in columns
        if (
            col not in key_columns
            and col not in skip_update
        )
    ]

    update_sql = ",\n            ".join(
        f"T.`{col}` = S.`{col}`"
        for col in update_columns
    )

    insert_cols = (
        columns
        + list((insert_extra or {}).keys())
    )

    insert_values = (
        [
            f"S.`{col}`"
            for col in columns
        ]
        + list((insert_extra or {}).values())
    )

    join_sql = " AND ".join(
        f"T.`{col}` = S.`{col}`"
        for col in key_columns
    )

    insert_column_sql = ", ".join(
        f"`{col}`"
        for col in insert_cols
    )

    insert_value_sql = ", ".join(
        insert_values
    )

    query = f"""
        MERGE `{table_id}` AS T

        USING `{staging_id}` AS S

        ON {join_sql}

        WHEN MATCHED THEN
            UPDATE SET
                {update_sql}

        WHEN NOT MATCHED THEN
            INSERT ({insert_column_sql})
            VALUES ({insert_value_sql})
    """

    job = client.query(query)

    job.result()

    logger.info(
        "MERGE PASS | %s | affected_rows=%s",
        table_id,
        job.num_dml_affected_rows
    )


# ============================================================
# 19. DAILY ADSET BUDGET SNAPSHOT
# ============================================================

def merge_adset_budget_snapshot():

    query = f"""
    MERGE `{BUDGET_TABLE}` AS T

    USING (
        SELECT
            CURRENT_DATE('Asia/Jakarta')
                AS snapshot_date,

            a.ad_account_id,
            a.business,
            a.campaign_id,
            c.campaign_name,
            a.adset_id,
            a.adset_name,
            a.start_time,
            a.end_time,
            a.daily_budget,
            a.lifetime_budget,
            a.budget_remaining,

            CASE
                WHEN COALESCE(
                    a.daily_budget, 0
                ) > 0
                    THEN a.daily_budget

                WHEN COALESCE(
                    a.lifetime_budget, 0
                ) > 0
                    THEN a.lifetime_budget

                ELSE NULL
            END AS ad_set_budget,

            CASE
                WHEN COALESCE(
                    a.daily_budget, 0
                ) > 0
                    THEN 'Daily'

                WHEN COALESCE(
                    a.lifetime_budget, 0
                ) > 0
                    THEN 'Lifetime'

                ELSE 'Using campaign budget'
            END AS ad_set_budget_type,

            CURRENT_TIMESTAMP()
                AS snapshot_at

        FROM `{STAGING_ADSET_TABLE}` AS a

        LEFT JOIN `{STAGING_CAMPAIGN_TABLE}` AS c
            ON a.ad_account_id = c.ad_account_id
            AND a.campaign_id = c.campaign_id

    ) AS S

    ON T.snapshot_date = S.snapshot_date
       AND T.ad_account_id = S.ad_account_id
       AND T.adset_id = S.adset_id

    WHEN MATCHED THEN
        UPDATE SET
            T.business = S.business,
            T.campaign_id = S.campaign_id,
            T.campaign_name = S.campaign_name,
            T.adset_name = S.adset_name,
            T.start_time = S.start_time,
            T.end_time = S.end_time,
            T.daily_budget = S.daily_budget,
            T.lifetime_budget = S.lifetime_budget,
            T.budget_remaining = S.budget_remaining,
            T.ad_set_budget = S.ad_set_budget,
            T.ad_set_budget_type = S.ad_set_budget_type,
            T.snapshot_at = S.snapshot_at

    WHEN NOT MATCHED THEN
        INSERT (
            snapshot_date,
            ad_account_id,
            business,
            campaign_id,
            campaign_name,
            adset_id,
            adset_name,
            start_time,
            end_time,
            daily_budget,
            lifetime_budget,
            budget_remaining,
            ad_set_budget,
            ad_set_budget_type,
            snapshot_at
        )

        VALUES (
            S.snapshot_date,
            S.ad_account_id,
            S.business,
            S.campaign_id,
            S.campaign_name,
            S.adset_id,
            S.adset_name,
            S.start_time,
            S.end_time,
            S.daily_budget,
            S.lifetime_budget,
            S.budget_remaining,
            S.ad_set_budget,
            S.ad_set_budget_type,
            S.snapshot_at
        )
    """

    client.query(query).result()

    logger.info(
        "Adset budget snapshot MERGE completed"
    )


# ============================================================
# 20. VALIDATE ADSET BUDGET SNAPSHOT
# ============================================================

def validate_adset_budget_snapshot():

    query = f"""
        WITH staging AS (
            SELECT
                business,
                COUNT(*) AS expected_rows,
                COUNT(DISTINCT adset_id)
                    AS expected_unique_adsets

            FROM `{STAGING_ADSET_TABLE}`

            GROUP BY business
        ),

        snapshot AS (
            SELECT
                business,
                COUNT(*) AS actual_rows,
                COUNT(DISTINCT adset_id)
                    AS actual_unique_adsets

            FROM `{BUDGET_TABLE}`

            WHERE snapshot_date =
                CURRENT_DATE('Asia/Jakarta')

            GROUP BY business
        )

        SELECT
            s.business,
            s.expected_rows,

            COALESCE(
                h.actual_rows, 0
            ) AS actual_rows,

            s.expected_unique_adsets,

            COALESCE(
                h.actual_unique_adsets, 0
            ) AS actual_unique_adsets,

            s.expected_rows =
                COALESCE(h.actual_rows, 0)
                AS row_count_match,

            s.expected_unique_adsets =
                COALESCE(h.actual_unique_adsets, 0)
                AS unique_adsets_match

        FROM staging AS s

        LEFT JOIN snapshot AS h
            USING (business)

        ORDER BY s.business
    """

    df = client.query(query).to_dataframe()

    cols = [
        "row_count_match",
        "unique_adsets_match"
    ]

    passed = (
        not df.empty
        and df[cols]
        .fillna(False)
        .all()
        .all()
    )

    if not passed:

        logger.error(
            "Budget snapshot mismatch:\n%s",
            df.to_string(index=False)
        )

        raise RuntimeError(
            "Adset budget snapshot validation failed"
        )

    logger.info(
        "Budget snapshot validation PASS\n%s",
        df.to_string(index=False)
    )


# ============================================================
# 21. PRODUCTION DUPLICATE VALIDATION
# ============================================================

def validate_production_duplicates():

    query = f"""
        SELECT
            SUM(duplicate_groups)
                AS duplicate_groups

        FROM (

            SELECT
                COUNT(*) AS duplicate_groups

            FROM (
                SELECT
                    ad_account_id,
                    campaign_id

                FROM `{CAMPAIGN_TABLE}`

                GROUP BY 1, 2
                HAVING COUNT(*) > 1
            )

            UNION ALL

            SELECT COUNT(*)

            FROM (
                SELECT
                    ad_account_id,
                    adset_id

                FROM `{ADSET_TABLE}`

                GROUP BY 1, 2
                HAVING COUNT(*) > 1
            )

            UNION ALL

            SELECT COUNT(*)

            FROM (
                SELECT
                    ad_account_id,
                    ad_id

                FROM `{AD_TABLE}`

                GROUP BY 1, 2
                HAVING COUNT(*) > 1
            )

            UNION ALL

            SELECT COUNT(*)

            FROM (
                SELECT
                    date,
                    ad_account_id,
                    ad_id

                FROM `{INSIGHTS_TABLE}`

                GROUP BY 1, 2, 3
                HAVING COUNT(*) > 1
            )
        )
    """

    df = client.query(query).to_dataframe()

    count = int(
        df["duplicate_groups"]
        .fillna(0)
        .iloc[0]
    )

    if count:

        raise RuntimeError(
            "Production duplicate validation failed: "
            f"{count} groups"
        )

    logger.info(
        "Production duplicate validation: PASS"
    )


# ============================================================
# 22. PRODUCTION RELATIONSHIP VALIDATION
# ============================================================

def validate_production_relationships():

    query = f"""
        SELECT
            COUNTIF(
                c.campaign_id IS NULL
            ) AS missing_campaign,

            COUNTIF(
                s.adset_id IS NULL
            ) AS missing_adset,

            COUNTIF(
                a.ad_id IS NULL
            ) AS missing_ad

        FROM `{INSIGHTS_TABLE}` AS i

        LEFT JOIN `{CAMPAIGN_TABLE}` AS c
            ON i.ad_account_id = c.ad_account_id
            AND i.campaign_id = c.campaign_id

        LEFT JOIN `{ADSET_TABLE}` AS s
            ON i.ad_account_id = s.ad_account_id
            AND i.adset_id = s.adset_id

        LEFT JOIN `{AD_TABLE}` AS a
            ON i.ad_account_id = a.ad_account_id
            AND i.ad_id = a.ad_id
    """

    row = next(
        iter(client.query(query).result())
    )

    missing = {
        key: int(row[key])
        for key in (
            "missing_campaign",
            "missing_adset",
            "missing_ad"
        )
    }

    logger.info(
        "Production relationships: %s",
        missing
    )

    if any(missing.values()):

        raise RuntimeError(
            "Production relationship validation failed"
        )

    logger.info(
        "Production relationship validation: PASS"
    )


# ============================================================
# 23. STAGING VS PRODUCTION INSIGHTS
# ============================================================

def validate_insight_snapshot():
    """
    Validate that the rolling insight snapshot and production metrics agree.

    Production uses MERGE and intentionally preserves rows that are no longer
    returned by the current Meta API response. Therefore, production row_count
    can be greater than staging row_count even when all business metrics match.
    Row count is logged as a diagnostic, while metric mismatches still fail
    the ETL.
    """

    query = f"""
        WITH staging AS (
            SELECT
                business,
                COUNT(*) AS row_count,
                SUM(spend) AS spend,
                SUM(impressions) AS impressions,
                SUM(reach) AS reach,
                SUM(clicks) AS clicks,
                SUM(leads) AS leads
            FROM `{STAGING_INSIGHTS_TABLE}`
            GROUP BY business
        ),

        production AS (
            SELECT
                business,
                COUNT(*) AS row_count,
                SUM(spend) AS spend,
                SUM(impressions) AS impressions,
                SUM(reach) AS reach,
                SUM(clicks) AS clicks,
                SUM(leads) AS leads
            FROM `{INSIGHTS_TABLE}`
            WHERE date BETWEEN
                DATE('{INSIGHT_START_DATE}')
                AND DATE('{INSIGHT_END_DATE}')
              AND business IN (
                  'ESC',
                  'ESL',
                  'EHL',
                  'SKIN+',
                  'SLIM+'
              )
            GROUP BY business
        )

        SELECT
            s.business,
            s.row_count AS staging_row_count,
            COALESCE(p.row_count, 0) AS production_row_count,
            s.row_count = COALESCE(p.row_count, 0)
                AS row_count_match,
            s.spend = p.spend AS spend_match,
            s.impressions = p.impressions AS impressions_match,
            s.reach = p.reach AS reach_match,
            s.clicks = p.clicks AS clicks_match,
            s.leads = p.leads AS leads_match
        FROM staging AS s
        LEFT JOIN production AS p
            USING (business)
        ORDER BY s.business
    """

    df = client.query(query).to_dataframe()

    metric_cols = [
        "spend_match",
        "impressions_match",
        "reach_match",
        "clicks_match",
        "leads_match"
    ]

    passed = (
        not df.empty
        and len(df) == len(ACCOUNT_MAP)
        and df[metric_cols].fillna(False).all().all()
    )

    if not passed:
        logger.error(
            "Insight snapshot metric mismatch:\\n%s",
            df.to_string(index=False)
        )
        raise RuntimeError(
            "Insight staging vs production metric validation failed"
        )

    row_count_mismatches = df.loc[~df["row_count_match"].fillna(False)]

    if not row_count_mismatches.empty:
        logger.warning(
            "Insight row counts differ between staging and production. "
            "This is allowed for MERGE-based historical preservation; "
            "metric totals must still match. Details:\\n%s",
            row_count_mismatches[
                ["business", "staging_row_count", "production_row_count"]
            ].to_string(index=False)
        )

    logger.info(
        "Insight staging vs production metric validation: PASS\\n%s",
        df.to_string(index=False)
    )


# ============================================================
# 24. FRESHNESS LOGGING
# ============================================================

def log_freshness():

    query = f"""
        SELECT
            business,
            MIN(date) AS min_date,
            MAX(date) AS max_date,
            COUNT(*) AS row_count,
            SUM(spend) AS spend,
            SUM(leads) AS leads

        FROM `{INSIGHTS_TABLE}`

        WHERE business IN (
            'ESC',
            'ESL',
            'EHL',
            'SKIN+',
            'SLIM+'
        )

        GROUP BY business

        ORDER BY business
    """

    df = client.query(query).to_dataframe()

    logger.info(
        "Insights freshness:\n%s",
        df.to_string(index=False)
    )


# ============================================================
# 25. EXTRACTION SUMMARY
# ============================================================

def log_extraction_summary(
    campaigns,
    adsets,
    ads,
    insights
):

    logger.info(
        "========================================"
    )

    logger.info(
        "EXTRACTION SUMMARY"
    )

    logger.info(
        "========================================"
    )

    for business in ACCOUNT_MAP:

        subset = insights.loc[
            insights["business"] == business
        ]

        logger.info(
            "%s | campaigns=%s | adsets=%s | "
            "ads=%s | insights=%s | spend=%s | leads=%s",

            business,

            int(
                (
                    campaigns["business"] == business
                ).sum()
            ),

            int(
                (
                    adsets["business"] == business
                ).sum()
            ),

            int(
                (
                    ads["business"] == business
                ).sum()
            ),

            len(subset),

            sum(subset["spend"]),

            int(subset["leads"].sum())
        )


# ============================================================
# 26. MAIN EXECUTION
# ============================================================

def main():

    logger.info(
        "========================================"
    )

    logger.info(
        "META ADS ETL START | %s",
        RUN_TIMESTAMP
    )

    logger.info(
        "Project=%s | Dataset=%s | API=%s",
        PROJECT_ID,
        DATASET_ID,
        META_API_VERSION
    )

    logger.info(
        "Insight range: %s -> %s",
        INSIGHT_START_DATE,
        INSIGHT_END_DATE
    )

    logger.info(
        "Accounts: %s",
        ", ".join(ACCOUNT_MAP)
    )

    logger.info(
        "Rate limiting | throttle_at=%.0f%% | cooldowns=%s | "
        "max_cooldowns_per_request=%s | cooldown_budget=%ss | "
        "async_insights=%s",
        USAGE_THRESHOLD_PCT,
        RATE_LIMIT_COOLDOWNS,
        RATE_LIMIT_MAX_RETRIES,
        RATE_LIMIT_TOTAL_BUDGET_SECONDS,
        INSIGHTS_ASYNC
    )

    # --------------------------------------------------------
    # A. ENVIRONMENT VALIDATION
    # --------------------------------------------------------

    validate_environment()

    # --------------------------------------------------------
    # B. EXTRACT ALL DATA
    # --------------------------------------------------------

    campaigns, adsets, ads, insights = extract_all()

    logger.info(
        "Extraction completed | "
        "campaigns=%s | adsets=%s | ads=%s | insights=%s",
        len(campaigns),
        len(adsets),
        len(ads),
        len(insights)
    )

    # --------------------------------------------------------
    # C. NORMALIZATION
    # --------------------------------------------------------

    campaigns = normalize_master(
        campaigns
    )

    adsets = normalize_adsets(
        adsets
    )

    ads = normalize_master(
        ads
    )

    insights = normalize_insights(
        insights
    )

    # --------------------------------------------------------
    # D. RECOVER MISSING ADS
    # --------------------------------------------------------

    # This step handles insight ad IDs that are absent
    # from the latest Meta /ads extraction.
    #
    # Check historical BigQuery first.
    # If absent, try batched Meta lookup.
    # Never discard insights silently.

    ads = recover_missing_ads(
        ads,
        insights
    )

    # --------------------------------------------------------
    # E. PRE-LOAD VALIDATION
    # --------------------------------------------------------

    validate_dataframe(
        "campaigns",
        campaigns,
        ["ad_account_id", "campaign_id"]
    )

    validate_dataframe(
        "adsets",
        adsets,
        ["ad_account_id", "adset_id"]
    )

    validate_dataframe(
        "ads",
        ads,
        ["ad_account_id", "ad_id"]
    )

    validate_dataframe(
        "insights",
        insights,
        ["date", "ad_account_id", "ad_id"]
    )

    validate_api_relationships(
        campaigns,
        adsets,
        ads,
        insights
    )

    logger.info(
        "Pre-load validation: PASS"
    )

    # --------------------------------------------------------
    # F. EXTRACTION SUMMARY
    # --------------------------------------------------------

    log_extraction_summary(
        campaigns,
        adsets,
        ads,
        insights
    )

    # --------------------------------------------------------
    # G. LOAD STAGING TABLES
    # --------------------------------------------------------

    staging_jobs = [
        (
            campaigns,
            STAGING_CAMPAIGN_TABLE,
            CAMPAIGN_SCHEMA
        ),
        (
            adsets,
            STAGING_ADSET_TABLE,
            ADSET_SCHEMA
        ),
        (
            ads,
            STAGING_AD_TABLE,
            AD_SCHEMA
        ),
        (
            insights,
            STAGING_INSIGHTS_TABLE,
            INSIGHT_SCHEMA
        )
    ]

    for df, table_id, schema in staging_jobs:

        load_staging(
            df,
            table_id,
            schema
        )

    logger.info(
        "All staging tables loaded"
    )

    # --------------------------------------------------------
    # H. MERGE CAMPAIGNS
    # --------------------------------------------------------

    merge_master(
        CAMPAIGN_TABLE,
        STAGING_CAMPAIGN_TABLE,
        CAMPAIGN_SCHEMA,
        ["ad_account_id", "campaign_id"],
        insert_extra={
            "campaign_type": "NULL"
        }
    )

    # --------------------------------------------------------
    # I. MERGE ADSETS
    # --------------------------------------------------------

    merge_master(
        ADSET_TABLE,
        STAGING_ADSET_TABLE,
        ADSET_SCHEMA,
        ["ad_account_id", "adset_id"]
    )

    # --------------------------------------------------------
    # J. MERGE ADS
    # --------------------------------------------------------

    merge_master(
        AD_TABLE,
        STAGING_AD_TABLE,
        AD_SCHEMA,
        ["ad_account_id", "ad_id"]
    )

    # --------------------------------------------------------
    # K. MERGE INSIGHTS
    # --------------------------------------------------------

    merge_master(
        INSIGHTS_TABLE,
        STAGING_INSIGHTS_TABLE,
        INSIGHT_SCHEMA,
        ["date", "ad_account_id", "ad_id"],
        skip_update=("created_at",)
    )

    # --------------------------------------------------------
    # L. HISTORICAL BUDGET SNAPSHOT
    # --------------------------------------------------------

    merge_adset_budget_snapshot()

    validate_adset_budget_snapshot()

    logger.info(
        "All production MERGEs completed"
    )

    # --------------------------------------------------------
    # M. POST-LOAD VALIDATION
    # --------------------------------------------------------

    validate_production_duplicates()

    validate_production_relationships()

    validate_insight_snapshot()

    # --------------------------------------------------------
    # N. FRESHNESS LOGGING
    # --------------------------------------------------------

    log_freshness()

    # --------------------------------------------------------
    # O. SUCCESS
    # --------------------------------------------------------

    logger.info(
        "========================================"
    )

    logger.info(
        "META ADS ETL COMPLETED SUCCESSFULLY"
    )

    logger.info(
        "========================================"
    )


# ============================================================
# 27. ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:
        main()

    except Exception:

        logger.exception(
            "META ADS ETL FAILED"
        )

        sys.exit(1)
