"""
Meta Marketing API -> BigQuery: Ad Creative & Instagram Content ETL

Companion to the Meta Ads ETL (same accounts, tokens, rate-limit handling,
staging + MERGE pattern).

Businesses:
- ESC
- ESL
- EHL
- SKIN+
- SLIM+

Destination tables:
- raw.meta_ad_creatives     one row per ad: creative ID, primary text,
                            headline, CTA, video/image, FB post ID,
                            Instagram media (reel/post) ID and permalink
- raw.meta_instagram_media  one row per Instagram media ID: media type,
                            REELS/FEED/STORY, caption, permalink, timestamp

Strategy:
- Creatives: full snapshot of /ads with creative fields expanded, MERGE
  on (ad_account_id, ad_id). Rows for ads no longer returned are kept.
- Instagram media: incremental. Only media IDs not yet in BigQuery are
  looked up (set IG_MEDIA_REFRESH_ALL=true to re-fetch everything).
  Media the token cannot read is stored with fetch_status='unavailable'
  so it is not retried every run.
- The Instagram step is best effort: if it fails, the creative load
  still stands and the next run picks up the remaining media IDs.
- Production tables are never truncated.

Find a reel after loading:
    SELECT *
    FROM raw.meta_ad_creatives
    WHERE '18155851168532730' IN (
        effective_instagram_media_id, source_instagram_media_id
    )
"""

import json
import logging
import os
import random
import sys
import time

from datetime import datetime, timezone
from urllib.parse import (
    parse_qsl, unquote, urlencode, urlsplit, urlunsplit
)
from zoneinfo import ZoneInfo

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

logger = logging.getLogger("meta_creatives_etl")

PROJECT_ID = os.getenv("GCP_PROJECT_ID", "euromedica-495509")
DATASET_ID = os.getenv("BQ_DATASET_ID", "raw")
META_API_VERSION = os.getenv("META_API_VERSION", "v20.0")
META_BASE_URL = f"https://graph.facebook.com/{META_API_VERSION}"

# Creative fields make /ads responses heavy. If Meta returns
# "Please reduce the amount of data", lower this to 50.
ADS_PAGE_LIMIT = int(os.getenv("CREATIVE_PAGE_LIMIT", "100"))

# On "Please reduce the amount of data" the page size is halved
# automatically, down to this floor, instead of retrying the same request.
MIN_PAGE_LIMIT = int(os.getenv("CREATIVE_MIN_PAGE_LIMIT", "5"))

# /ads excludes ARCHIVED ads by default (same as the main ETL).
# Set true once for a historical backfill of archived ads.
INCLUDE_ARCHIVED = (
    os.getenv("CREATIVE_INCLUDE_ARCHIVED", "false").lower() == "true"
)

FETCH_IG_MEDIA = os.getenv("FETCH_IG_MEDIA", "true").lower() == "true"

IG_REFRESH_ALL = (
    os.getenv("IG_MEDIA_REFRESH_ALL", "false").lower() == "true"
)

IG_BATCH_SIZE = 50  # Graph API ?ids= limit

RETRYABLE_META_CODES = {1, 2, 4, 32, 613}
USER_REQUEST_LIMIT_CODE = 17

RATE_LIMIT_MAX_RETRIES = int(
    os.getenv("META_RATE_LIMIT_MAX_RETRIES", "2")
)
RATE_LIMIT_MAX_SLEEP_SECONDS = int(
    os.getenv("META_RATE_LIMIT_MAX_SLEEP_SECONDS", "900")
)
REQUEST_PACING_SECONDS = float(
    os.getenv("META_REQUEST_PACING_SECONDS", "1.0")
)
USAGE_THRESHOLD_PCT = float(
    os.getenv("META_USAGE_THRESHOLD_PCT", "85")
)

USAGE_HEADERS = (
    "X-Business-Use-Case-Usage",
    "X-App-Usage",
    "X-Ad-Account-Usage",
)

# Business Use Case (per ad account / per IG account) rate limits.
# 80004 = ads management ("too many calls to this ad-account"),
# 80000 = ads insights, 80002 = Instagram. Like code 17, these need
# a cooldown until the ad account's usage window resets.
BUC_RATE_LIMIT_CODES = {
    80000, 80001, 80002, 80003, 80004, 80005,
    80006, 80008, 80009, 80014,
}

TOKENS = {
    "ESC_ESL": os.getenv("META_ACCESS_TOKEN_ESC_ESL"),
    "EHL_SKIN_SLIM": os.getenv("META_ACCESS_TOKEN_EHL_SKIN_SLIM"),
}

ACCOUNT_MAP = {
    "ESC": {"account_id": "1628780491558772", "token_group": "ESC_ESL"},
    "ESL": {"account_id": "920425547333015", "token_group": "ESC_ESL"},
    "EHL": {"account_id": "2157422891666239", "token_group": "EHL_SKIN_SLIM"},
    "SKIN+": {"account_id": "442218880261676", "token_group": "EHL_SKIN_SLIM"},
    "SLIM+": {"account_id": "1351762923408868", "token_group": "EHL_SKIN_SLIM"},
}

ARCHIVE_INCLUSIVE_STATUSES = [
    "ACTIVE", "PAUSED", "PENDING_REVIEW", "DISAPPROVED",
    "PREAPPROVED", "PENDING_BILLING_INFO", "CAMPAIGN_PAUSED",
    "ADSET_PAUSED", "IN_PROCESS", "WITH_ISSUES", "ARCHIVED",
]

CREATIVE_FIELDS = [
    "id",
    "name",
    "status",
    "object_type",
    "title",
    "body",
    "call_to_action_type",
    "image_url",
    "thumbnail_url",
    "video_id",
    "effective_object_story_id",
    "object_story_id",
    "effective_instagram_media_id",
    "source_instagram_media_id",
    "instagram_permalink_url",
    "object_story_spec",
    "asset_feed_spec",
    "url_tags",
]

AD_FIELDS = ",".join([
    "id",
    "name",
    "campaign_id",
    "adset_id",
    "status",
    "effective_status",
    "created_time",
    "updated_time",
    "creative{" + ",".join(CREATIVE_FIELDS) + "}",
])

IG_MEDIA_FIELDS = ",".join([
    "id",
    "media_type",
    "media_product_type",
    "caption",
    "permalink",
    "username",
    "thumbnail_url",
    "timestamp",
])


# ============================================================
# 2. BIGQUERY TABLES
# ============================================================

PREFIX = f"{PROJECT_ID}.{DATASET_ID}"

CREATIVE_TABLE = f"{PREFIX}.meta_ad_creatives"
IG_MEDIA_TABLE = f"{PREFIX}.meta_instagram_media"

STAGING_CREATIVE_TABLE = f"{PREFIX}._staging_meta_ad_creatives"
STAGING_IG_MEDIA_TABLE = f"{PREFIX}._staging_meta_instagram_media"


# ============================================================
# 3. RUN INFORMATION
# ============================================================

JAKARTA_TIMEZONE = ZoneInfo("Asia/Jakarta")

RUN_TIMESTAMP = datetime.now(timezone.utc)

logger.info(
    "ETL run UTC: %s | Jakarta: %s",
    RUN_TIMESTAMP.isoformat(),
    RUN_TIMESTAMP.astimezone(JAKARTA_TIMEZONE).isoformat()
)

client = bigquery.Client(project=PROJECT_ID)


# ============================================================
# 4. ENVIRONMENT VALIDATION
# ============================================================

def validate_environment():

    for name, token in TOKENS.items():
        if not token:
            raise RuntimeError(f"Meta access token not configured: {name}")

    ids = [c["account_id"] for c in ACCOUNT_MAP.values()]

    if len(ids) != len(set(ids)):
        raise RuntimeError("Duplicate ad account IDs in ACCOUNT_MAP")

    logger.info("Environment validation: PASS")


# ============================================================
# 5. META API REQUEST (same behaviour as the Meta Ads ETL)
# ============================================================

class MetaUserRateLimitError(RuntimeError):
    """
    Meta rate limit reached: user-level (code 17) or ad-account /
    Business Use Case level (codes 800xx, e.g. 80004).
    """


class MetaDataTooLargeError(RuntimeError):
    """
    Meta code 1 "Please reduce the amount of data you're asking for".
    Retrying the same request never helps; ask for a smaller page.
    """


def is_too_much_data(code, message):

    return (
        code == 1
        and "reduce the amount of data" in str(message or "").lower()
    )


def _num(value):

    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def parse_usage_headers(response):
    """
    Parse Meta rate-limit headers into percentages and a wait time
    in SECONDS.

    - X-Business-Use-Case-Usage: estimated_time_to_regain_access is
      in MINUTES, converted to seconds here.
    - X-Ad-Account-Usage: acc_id_util_pct (percent) and
      reset_time_duration (seconds).
    - X-App-Usage: percentages only.
    """

    usage = {
        "call_count": 0.0,
        "total_cputime": 0.0,
        "total_time": 0.0,
        "acc_id_util_pct": 0.0,
        "estimated_time_to_regain_access": 0,
        "sources": [],
    }

    for header in USAGE_HEADERS:

        raw = response.headers.get(header)

        if not raw:
            continue

        try:
            data = json.loads(unquote(raw))
        except (ValueError, TypeError):
            logger.debug("Unable to parse usage header %s", header)
            continue

        if header == "X-Ad-Account-Usage" and isinstance(data, dict):

            usage["acc_id_util_pct"] = max(
                usage["acc_id_util_pct"], _num(data.get("acc_id_util_pct"))
            )

            usage["estimated_time_to_regain_access"] = max(
                usage["estimated_time_to_regain_access"],
                int(_num(data.get("reset_time_duration")))
            )

            usage["sources"].append(header)
            continue

        regain_to_seconds = (
            60 if header == "X-Business-Use-Case-Usage" else 1
        )

        entries = []

        if isinstance(data, dict):
            metric_keys = ("call_count", "total_cputime", "total_time")
            if any(key in data for key in metric_keys):
                entries.append(data)
            else:
                for value in data.values():
                    if isinstance(value, list):
                        entries.extend(v for v in value if isinstance(v, dict))
                    elif isinstance(value, dict):
                        entries.append(value)

        for entry in entries:

            for metric in ("call_count", "total_cputime", "total_time"):
                try:
                    value = float(entry.get(metric, 0) or 0)
                except (TypeError, ValueError):
                    value = 0.0
                usage[metric] = max(usage[metric], value)

            regain = int(
                _num(entry.get("estimated_time_to_regain_access"))
            ) * regain_to_seconds

            usage["estimated_time_to_regain_access"] = max(
                usage["estimated_time_to_regain_access"], regain
            )

        usage["sources"].append(header)

    return usage


def log_usage(usage):

    if not usage["sources"]:
        return

    logger.info(
        "Meta API usage | call_count=%.1f%% | total_cputime=%.1f%% | "
        "total_time=%.1f%% | ad_account=%.1f%% | regain_access=%ss | "
        "sources=%s",
        usage["call_count"],
        usage["total_cputime"],
        usage["total_time"],
        usage["acc_id_util_pct"],
        usage["estimated_time_to_regain_access"],
        ",".join(usage["sources"])
    )


def throttle_from_usage(usage):

    if not usage["sources"]:
        return

    log_usage(usage)

    peak = max(
        usage["call_count"],
        usage["total_cputime"],
        usage["total_time"],
        usage["acc_id_util_pct"],
    )

    if peak < USAGE_THRESHOLD_PCT:
        return

    wait = float(usage["estimated_time_to_regain_access"])

    if wait <= 0:
        wait = max(peak - USAGE_THRESHOLD_PCT, 1.0)

    wait = min(wait, float(RATE_LIMIT_MAX_SLEEP_SECONDS))

    logger.warning(
        "Meta API usage at %.1f%% (threshold %.0f%%). Throttling for %.1fs",
        peak, USAGE_THRESHOLD_PCT, wait
    )

    time.sleep(wait)


def meta_get(url, access_token, params=None, max_retries=8):

    request_params = dict(params or {})

    if "access_token=" not in url:
        request_params["access_token"] = access_token

    retries = 0

    while retries < max_retries:

        retries += 1

        try:

            response = requests.get(url, params=request_params, timeout=90)

            usage = parse_usage_headers(response)

            try:
                payload = response.json()
            except ValueError:
                payload = None

            if response.ok:

                if not isinstance(payload, dict):
                    raise RuntimeError(
                        "Meta API returned invalid JSON structure"
                    )

                if "error" in payload:
                    raise RuntimeError(f"Meta API error: {payload['error']}")

                throttle_from_usage(usage)

                if REQUEST_PACING_SECONDS > 0:
                    time.sleep(REQUEST_PACING_SECONDS)

                return payload

            error = (
                payload.get("error", {}) if isinstance(payload, dict) else {}
            )

            code = error.get("code")
            message = error.get("message", response.text[:500])

            detail = (
                f"HTTP={response.status_code} | code={code} | "
                f"subcode={error.get('error_subcode')} | message={message}"
            )

            if (
                code == USER_REQUEST_LIMIT_CODE
                or code in BUC_RATE_LIMIT_CODES
            ):

                log_usage(usage)

                regain = usage["estimated_time_to_regain_access"]

                wait = (
                    float(regain) if regain > 0
                    else float(RATE_LIMIT_MAX_SLEEP_SECONDS)
                )
                wait = min(wait, float(RATE_LIMIT_MAX_SLEEP_SECONDS))

                if retries >= RATE_LIMIT_MAX_RETRIES:
                    raise MetaUserRateLimitError(
                        f"Meta rate limit reached (code={code}). "
                        f"retries={retries} | "
                        f"estimated_time_to_regain_access={regain}s | "
                        f"{detail}"
                    )

                logger.warning(
                    "Meta rate limit (code=%s) | retry %s/%s in %.1fs | %s",
                    code, retries, RATE_LIMIT_MAX_RETRIES, wait, detail
                )

                time.sleep(wait)
                continue

            if is_too_much_data(code, message):
                raise MetaDataTooLargeError(
                    f"Meta API response too large: {detail}"
                )

            retryable = (
                response.status_code == 429
                or response.status_code >= 500
                or code in RETRYABLE_META_CODES
            )

            if not retryable or retries >= max_retries:
                raise RuntimeError(f"Meta API request failed: {detail}")

        except (requests.ConnectionError, requests.Timeout) as exc:

            if retries >= max_retries:
                raise RuntimeError(f"Meta API network failure: {exc}") from exc

            detail = str(exc)

        wait = min(2 ** retries, 60) + random.uniform(0, 1)

        logger.warning(
            "Retrying Meta API (%s/%s) after %.1fs: %s",
            retries, max_retries, wait, detail
        )

        time.sleep(wait)

    raise RuntimeError("Unexpected Meta API failure")


def with_limit(url, limit):
    """Return a paging URL with its limit= parameter replaced."""

    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    query["limit"] = str(limit)

    return urlunsplit(parts._replace(query=urlencode(query)))


def fetch_paginated(url, access_token, params=None):
    """
    Follow cursor paging. If Meta says a page is too large, halve the
    page size and request the same page again (cursors stay valid with
    a different limit). The smaller size is kept for the rest of the run.
    """

    output = []
    page = 1

    request_url = url
    request_params = dict(params or {})
    limit = int(request_params.get("limit", ADS_PAGE_LIMIT))

    while True:

        try:
            payload = meta_get(request_url, access_token, request_params)

        except MetaDataTooLargeError:

            if limit <= MIN_PAGE_LIMIT:
                raise

            limit = max(limit // 2, MIN_PAGE_LIMIT)

            logger.warning(
                "Page %s too large for Meta. Retrying with limit=%s",
                page, limit
            )

            if request_params:
                request_params["limit"] = limit
            else:
                request_url = with_limit(request_url, limit)

            continue

        data = payload.get("data", [])

        if not isinstance(data, list):
            raise RuntimeError(
                f"Meta API returned invalid data list on page {page}"
            )

        output.extend(data)

        logger.info("Page %s: %s rows (limit=%s)", page, len(data), limit)

        next_url = (payload.get("paging") or {}).get("next")

        if not next_url:
            return output

        # next_url already carries access_token, cursor and fields.
        request_url = with_limit(next_url, limit)
        request_params = None
        page += 1


# ============================================================
# 6. TEXT HELPERS
# ============================================================

def dedupe(values):
    """Drop blanks and duplicates, keep first-seen order."""

    seen = set()
    output = []

    for value in values:

        if not isinstance(value, str):
            continue

        text = value.strip()

        if text and text not in seen:
            seen.add(text)
            output.append(text)

    return output


def texts_from_story_spec(spec):
    """Primary text / headline from object_story_spec (non-dynamic ads)."""

    bodies, titles = [], []

    if not isinstance(spec, dict):
        return bodies, titles

    for key in ("video_data", "link_data", "photo_data", "template_data"):

        data = spec.get(key)

        if not isinstance(data, dict):
            continue

        bodies.extend([data.get("message"), data.get("caption")])
        titles.extend([data.get("title"), data.get("name")])

        for child in data.get("child_attachments") or []:
            if isinstance(child, dict):
                titles.append(child.get("name"))

    return bodies, titles


def texts_from_asset_feed(spec):
    """Primary texts / headlines from asset_feed_spec (dynamic creative)."""

    if not isinstance(spec, dict):
        return [], []

    bodies = [
        b.get("text") for b in spec.get("bodies") or []
        if isinstance(b, dict)
    ]

    titles = [
        t.get("text") for t in spec.get("titles") or []
        if isinstance(t, dict)
    ]

    return bodies, titles


def to_json(value):

    if value in (None, "", [], {}):
        return None

    return json.dumps(value, ensure_ascii=False)


def to_str(value):

    return str(value) if value not in (None, "") else None


# ============================================================
# 7. CREATIVE EXTRACTION
# ============================================================

def extract_creatives(business, account_id, token):

    logger.info("Extracting ad creatives - %s", business)

    params = {"fields": AD_FIELDS, "limit": ADS_PAGE_LIMIT}

    if INCLUDE_ARCHIVED:
        params["effective_status"] = json.dumps(ARCHIVE_INCLUSIVE_STATUSES)

    rows = fetch_paginated(
        f"{META_BASE_URL}/act_{account_id}/ads", token, params
    )

    output = []

    for row in rows:

        if not row.get("id"):
            continue

        creative = row.get("creative") or {}
        story_spec = creative.get("object_story_spec")
        feed_spec = creative.get("asset_feed_spec")

        story_bodies, story_titles = texts_from_story_spec(story_spec)
        feed_bodies, feed_titles = texts_from_asset_feed(feed_spec)

        bodies = dedupe([creative.get("body")] + story_bodies + feed_bodies)
        titles = dedupe([creative.get("title")] + story_titles + feed_titles)

        output.append({
            "ad_account_id": str(account_id),
            "business": business,
            "campaign_id": to_str(row.get("campaign_id")),
            "adset_id": to_str(row.get("adset_id")),
            "ad_id": str(row["id"]),
            "ad_name": row.get("name"),
            "ad_status": row.get("status"),
            "ad_effective_status": row.get("effective_status"),
            "ad_created_time": row.get("created_time"),
            "ad_updated_time": row.get("updated_time"),
            "creative_id": to_str(creative.get("id")),
            "creative_name": creative.get("name"),
            "creative_status": creative.get("status"),
            "object_type": creative.get("object_type"),
            "call_to_action_type": creative.get("call_to_action_type"),
            "primary_text": bodies[0] if bodies else None,
            "headline": titles[0] if titles else None,
            "all_primary_texts": to_json(bodies),
            "all_headlines": to_json(titles),
            "video_id": to_str(creative.get("video_id")),
            "image_url": creative.get("image_url"),
            "thumbnail_url": creative.get("thumbnail_url"),
            "effective_object_story_id": to_str(
                creative.get("effective_object_story_id")
            ),
            "object_story_id": to_str(creative.get("object_story_id")),
            "effective_instagram_media_id": to_str(
                creative.get("effective_instagram_media_id")
            ),
            "source_instagram_media_id": to_str(
                creative.get("source_instagram_media_id")
            ),
            "instagram_permalink_url": creative.get(
                "instagram_permalink_url"
            ),
            "url_tags": creative.get("url_tags"),
            "object_story_spec_json": to_json(story_spec),
            "asset_feed_spec_json": to_json(feed_spec),
            "etl_loaded_at": RUN_TIMESTAMP,
        })

    logger.info("%s creatives extracted: %s", business, len(output))

    return output


def extract_all_creatives():

    rows = []

    for business, config in ACCOUNT_MAP.items():

        logger.info(
            "ACCOUNT START | business=%s | account_id=%s",
            business, config["account_id"]
        )

        rows.extend(
            extract_creatives(
                business,
                config["account_id"],
                TOKENS[config["token_group"]]
            )
        )

        logger.info("ACCOUNT COMPLETE | %s", business)

    return pd.DataFrame(rows)


# ============================================================
# 8. INSTAGRAM MEDIA EXTRACTION
# ============================================================

def ig_row(media_id, business, data=None):

    data = data or {}

    return {
        "ig_media_id": str(media_id),
        "business": business,
        "fetch_status": "ok" if data else "unavailable",
        "media_type": data.get("media_type"),
        "media_product_type": data.get("media_product_type"),
        "caption": data.get("caption"),
        "permalink": data.get("permalink"),
        "username": data.get("username"),
        "thumbnail_url": data.get("thumbnail_url"),
        "media_timestamp": data.get("timestamp"),
        "etl_loaded_at": RUN_TIMESTAMP,
    }


def fetch_ig_media_one(media_id, token):

    try:
        return meta_get(
            f"{META_BASE_URL}/{media_id}",
            token,
            {"fields": IG_MEDIA_FIELDS}
        )

    except MetaUserRateLimitError:
        raise

    except Exception as exc:
        logger.warning(
            "Instagram media unavailable | id=%s | %s", media_id, exc
        )
        return None


def fetch_ig_media_batch(media_ids, token):
    """
    Look up up to 50 media IDs in one call. If any ID in the batch is
    unreadable Meta fails the whole call, so fall back to one by one.
    """

    try:
        payload = meta_get(
            f"{META_BASE_URL}/",
            token,
            {"ids": ",".join(media_ids), "fields": IG_MEDIA_FIELDS}
        )
        return {mid: payload.get(mid) for mid in media_ids}

    except MetaUserRateLimitError:
        raise

    except Exception as exc:
        logger.warning(
            "Batch Instagram lookup failed (%s ids), retrying one by one: %s",
            len(media_ids), exc
        )

    return {mid: fetch_ig_media_one(mid, token) for mid in media_ids}


def get_existing_ig_media_ids():

    if IG_REFRESH_ALL:
        return set()

    rows = client.query(
        f"SELECT ig_media_id FROM `{IG_MEDIA_TABLE}`"
    ).result()

    return {row["ig_media_id"] for row in rows}


def extract_ig_media(creatives):

    pairs = pd.concat([
        creatives[["effective_instagram_media_id", "business"]]
        .rename(columns={"effective_instagram_media_id": "ig_media_id"}),
        creatives[["source_instagram_media_id", "business"]]
        .rename(columns={"source_instagram_media_id": "ig_media_id"}),
    ])

    pairs = (
        pairs.dropna(subset=["ig_media_id"])
        .drop_duplicates(subset=["ig_media_id"])
    )

    existing = get_existing_ig_media_ids()

    todo = pairs.loc[~pairs["ig_media_id"].isin(existing)]

    logger.info(
        "Instagram media | referenced=%s | already_loaded=%s | to_fetch=%s",
        len(pairs), len(pairs) - len(todo), len(todo)
    )

    output = []

    for token_group in TOKENS:

        businesses = [
            b for b, c in ACCOUNT_MAP.items()
            if c["token_group"] == token_group
        ]

        group = todo.loc[todo["business"].isin(businesses)]

        ids = group["ig_media_id"].tolist()
        business_by_id = dict(zip(group["ig_media_id"], group["business"]))

        for start in range(0, len(ids), IG_BATCH_SIZE):

            batch = ids[start:start + IG_BATCH_SIZE]

            results = fetch_ig_media_batch(batch, TOKENS[token_group])

            for mid in batch:
                output.append(
                    ig_row(mid, business_by_id[mid], results.get(mid))
                )

            logger.info(
                "Instagram media %s | fetched %s/%s",
                token_group, min(start + IG_BATCH_SIZE, len(ids)), len(ids)
            )

    return pd.DataFrame(output)


# ============================================================
# 9. SCHEMAS
# ============================================================

def make_schema(columns, required=()):

    return [
        bigquery.SchemaField(
            name,
            dtype,
            mode="REQUIRED" if name in required else "NULLABLE"
        )
        for name, dtype in columns
    ]


CREATIVE_SCHEMA = make_schema(
    [
        ("ad_account_id", "STRING"),
        ("business", "STRING"),
        ("campaign_id", "STRING"),
        ("adset_id", "STRING"),
        ("ad_id", "STRING"),
        ("ad_name", "STRING"),
        ("ad_status", "STRING"),
        ("ad_effective_status", "STRING"),
        ("ad_created_time", "TIMESTAMP"),
        ("ad_updated_time", "TIMESTAMP"),
        ("creative_id", "STRING"),
        ("creative_name", "STRING"),
        ("creative_status", "STRING"),
        ("object_type", "STRING"),
        ("call_to_action_type", "STRING"),
        ("primary_text", "STRING"),
        ("headline", "STRING"),
        ("all_primary_texts", "STRING"),
        ("all_headlines", "STRING"),
        ("video_id", "STRING"),
        ("image_url", "STRING"),
        ("thumbnail_url", "STRING"),
        ("effective_object_story_id", "STRING"),
        ("object_story_id", "STRING"),
        ("effective_instagram_media_id", "STRING"),
        ("source_instagram_media_id", "STRING"),
        ("instagram_permalink_url", "STRING"),
        ("url_tags", "STRING"),
        ("object_story_spec_json", "STRING"),
        ("asset_feed_spec_json", "STRING"),
        ("etl_loaded_at", "TIMESTAMP"),
    ],
    required=("ad_account_id", "ad_id")
)


IG_MEDIA_SCHEMA = make_schema(
    [
        ("ig_media_id", "STRING"),
        ("business", "STRING"),
        ("fetch_status", "STRING"),
        ("media_type", "STRING"),
        ("media_product_type", "STRING"),
        ("caption", "STRING"),
        ("permalink", "STRING"),
        ("username", "STRING"),
        ("thumbnail_url", "STRING"),
        ("media_timestamp", "TIMESTAMP"),
        ("etl_loaded_at", "TIMESTAMP"),
    ],
    required=("ig_media_id",)
)


# ============================================================
# 10. NORMALIZATION & VALIDATION
# ============================================================

def normalize(df, schema):
    """Order columns as the schema and cast timestamps / strings."""

    df = df.reindex(columns=[f.name for f in schema])

    for field in schema:

        if field.field_type == "TIMESTAMP":
            df[field.name] = pd.to_datetime(
                df[field.name], utc=True, errors="coerce"
            )

        else:
            df[field.name] = df[field.name].astype("string")

    return df


def validate_dataframe(name, df, keys):

    if df.empty:
        raise RuntimeError(f"{name} extraction returned zero rows")

    duplicate_count = int(df.duplicated(subset=keys).sum())
    null_count = int(df[keys].isna().any(axis=1).sum())

    empty_count = sum(
        int(df[k].fillna("").astype(str).str.strip().eq("").sum())
        for k in keys
    )

    logger.info(
        "%s validation | rows=%s | duplicates=%s | null_keys=%s | "
        "empty_keys=%s",
        name, len(df), duplicate_count, null_count, empty_count
    )

    if duplicate_count or null_count or empty_count:
        raise RuntimeError(f"{name}: invalid or duplicate primary keys")


# ============================================================
# 11. LOAD & MERGE
# ============================================================

def ensure_table(table_id, schema):

    client.create_table(
        bigquery.Table(table_id, schema=schema),
        exists_ok=True
    )


def load_staging(df, table_id, schema):

    logger.info("Loading staging %s | rows=%s", table_id, len(df))

    job = client.load_table_from_dataframe(
        df,
        table_id,
        job_config=bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
        )
    )

    job.result()

    actual = client.get_table(table_id).num_rows

    if actual != len(df):
        raise RuntimeError(
            f"Staging mismatch {table_id}: expected={len(df)}, "
            f"actual={actual}"
        )

    logger.info("Staging PASS | %s | rows=%s", table_id, actual)


def merge_master(table_id, staging_id, schema, key_columns):

    columns = [f.name for f in schema]
    update_columns = [c for c in columns if c not in key_columns]

    update_sql = ",\n            ".join(
        f"T.`{c}` = S.`{c}`" for c in update_columns
    )
    join_sql = " AND ".join(f"T.`{c}` = S.`{c}`" for c in key_columns)
    insert_cols = ", ".join(f"`{c}`" for c in columns)
    insert_vals = ", ".join(f"S.`{c}`" for c in columns)

    job = client.query(f"""
        MERGE `{table_id}` AS T
        USING `{staging_id}` AS S
        ON {join_sql}
        WHEN MATCHED THEN
            UPDATE SET
            {update_sql}
        WHEN NOT MATCHED THEN
            INSERT ({insert_cols})
            VALUES ({insert_vals})
    """)

    job.result()

    logger.info(
        "MERGE PASS | %s | affected_rows=%s",
        table_id, job.num_dml_affected_rows
    )


# ============================================================
# 12. SUMMARY
# ============================================================

def log_creative_summary(df):

    logger.info("========================================")
    logger.info("CREATIVE EXTRACTION SUMMARY")
    logger.info("========================================")

    for business in ACCOUNT_MAP:

        subset = df.loc[df["business"] == business]

        logger.info(
            "%s | ads=%s | with_primary_text=%s | with_ig_media=%s | "
            "with_fb_post=%s | video=%s",
            business,
            len(subset),
            int(subset["primary_text"].notna().sum()),
            int(subset["effective_instagram_media_id"].notna().sum()),
            int(subset["effective_object_story_id"].notna().sum()),
            int(subset["video_id"].notna().sum()),
        )


# ============================================================
# 13. MAIN
# ============================================================

def run_ig_media_step(creatives):

    ig_media = extract_ig_media(creatives)

    if ig_media.empty:
        logger.info("No new Instagram media to load")
        return

    ig_media = normalize(ig_media, IG_MEDIA_SCHEMA)

    validate_dataframe("instagram_media", ig_media, ["ig_media_id"])

    logger.info(
        "Instagram media | ok=%s | unavailable=%s | reels=%s",
        int((ig_media["fetch_status"] == "ok").sum()),
        int((ig_media["fetch_status"] == "unavailable").sum()),
        int((ig_media["media_product_type"] == "REELS").sum()),
    )

    load_staging(ig_media, STAGING_IG_MEDIA_TABLE, IG_MEDIA_SCHEMA)

    merge_master(
        IG_MEDIA_TABLE,
        STAGING_IG_MEDIA_TABLE,
        IG_MEDIA_SCHEMA,
        ["ig_media_id"]
    )


def main():

    logger.info("========================================")
    logger.info("META CREATIVES ETL START | %s", RUN_TIMESTAMP)
    logger.info(
        "Project=%s | Dataset=%s | API=%s | include_archived=%s | "
        "fetch_ig_media=%s",
        PROJECT_ID, DATASET_ID, META_API_VERSION,
        INCLUDE_ARCHIVED, FETCH_IG_MEDIA
    )

    # A. Environment and tables
    validate_environment()

    ensure_table(CREATIVE_TABLE, CREATIVE_SCHEMA)
    ensure_table(IG_MEDIA_TABLE, IG_MEDIA_SCHEMA)

    # B. Creatives
    creatives = extract_all_creatives()
    creatives = normalize(creatives, CREATIVE_SCHEMA)

    validate_dataframe("creatives", creatives, ["ad_account_id", "ad_id"])

    log_creative_summary(creatives)

    load_staging(creatives, STAGING_CREATIVE_TABLE, CREATIVE_SCHEMA)

    merge_master(
        CREATIVE_TABLE,
        STAGING_CREATIVE_TABLE,
        CREATIVE_SCHEMA,
        ["ad_account_id", "ad_id"]
    )

    # C. Instagram media (best effort)
    if FETCH_IG_MEDIA:

        try:
            run_ig_media_step(creatives)

        except Exception:
            logger.exception(
                "Instagram media step failed. Creatives are loaded; "
                "remaining media IDs will be fetched on the next run."
            )

    logger.info("========================================")
    logger.info("META CREATIVES ETL COMPLETED")
    logger.info("========================================")


if __name__ == "__main__":

    try:
        main()

    except Exception:
        logger.exception("META CREATIVES ETL FAILED")
        sys.exit(1)
