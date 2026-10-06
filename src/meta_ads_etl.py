# ============================================================
# META ADS -> BIGQUERY PRODUCTION ETL
# ============================================================
#
# Sources:
# - Meta Marketing API
#
# Businesses:
# - ESC
# - ESL
#
# Destination tables:
# - raw.meta_campaigns
# - raw.meta_adsets
# - raw.meta_ads
# - raw.meta_ads_insights_daily
# - raw.meta_ads_historical_budget
#
# Strategy:
# - Campaigns: MERGE
# - Adsets: MERGE
# - Ads: MERGE
# - Insights: rolling lookback + MERGE
# - Adset budgets: daily historical snapshot + MERGE
# - Historical master rows are preserved.
# - Final tables are never truncated.
# ============================================================

import json
import logging
import os
import sys
import time

from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

import pandas as pd
import requests

from google.cloud import bigquery


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | "
        "%(levelname)s | "
        "%(message)s"
    ),
)

logger = logging.getLogger("meta_ads_etl")


# ============================================================
# CONFIGURATION
# ============================================================

PROJECT_ID = os.getenv(
    "GCP_PROJECT_ID",
    "euromedica-495509",
)

DATASET_ID = os.getenv(
    "BQ_DATASET_ID",
    "raw",
)

META_API_VERSION = os.getenv(
    "META_API_VERSION",
    "v20.0",
)

META_ACCESS_TOKEN = os.getenv(
    "META_ACCESS_TOKEN"
)

INSIGHT_LOOKBACK_DAYS = int(
    os.getenv(
        "INSIGHT_LOOKBACK_DAYS",
        "7",
    )
)


# ============================================================
# META ACCOUNTS
# ============================================================

ACCOUNT_MAP = {
    "ESC": "1628780491558772",
    "ESL": "920425547333015",
}


# ============================================================
# TABLES
# ============================================================

CAMPAIGN_TABLE = (
    f"{PROJECT_ID}."
    f"{DATASET_ID}."
    f"meta_campaigns"
)

ADSET_TABLE = (
    f"{PROJECT_ID}."
    f"{DATASET_ID}."
    f"meta_adsets"
)

AD_TABLE = (
    f"{PROJECT_ID}."
    f"{DATASET_ID}."
    f"meta_ads"
)

INSIGHTS_TABLE = (
    f"{PROJECT_ID}."
    f"{DATASET_ID}."
    f"meta_ads_insights_daily"
)

ADSET_BUDGET_SNAPSHOT_TABLE = (
    f"{PROJECT_ID}."
    f"{DATASET_ID}."
    f"meta_ads_historical_budget"
)


STAGING_CAMPAIGN_TABLE = (
    f"{PROJECT_ID}."
    f"{DATASET_ID}."
    f"_staging_meta_campaigns"
)

STAGING_ADSET_TABLE = (
    f"{PROJECT_ID}."
    f"{DATASET_ID}."
    f"_staging_meta_adsets"
)

STAGING_AD_TABLE = (
    f"{PROJECT_ID}."
    f"{DATASET_ID}."
    f"_staging_meta_ads"
)

STAGING_INSIGHTS_TABLE = (
    f"{PROJECT_ID}."
    f"{DATASET_ID}."
    f"_staging_meta_ads_insights_daily"
)


# ============================================================
# META
# ============================================================

META_BASE_URL = (
    f"https://graph.facebook.com/"
    f"{META_API_VERSION}"
)

LEAD_ACTION_TYPE = (
    "onsite_conversion."
    "messaging_conversation_started_7d"
)


# ============================================================
# RUN INFORMATION
# ============================================================

RUN_TIMESTAMP = datetime.now(
    timezone.utc
)

TODAY_UTC = RUN_TIMESTAMP.date()

INSIGHT_END_DATE = (
    TODAY_UTC
    - timedelta(days=1)
)

INSIGHT_START_DATE = (
    INSIGHT_END_DATE
    - timedelta(
        days=INSIGHT_LOOKBACK_DAYS - 1
    )
)


# ============================================================
# BIGQUERY CLIENT
# ============================================================

client = bigquery.Client(
    project=PROJECT_ID
)


# ============================================================
# BASIC VALIDATION
# ============================================================

def validate_environment():

    if not META_ACCESS_TOKEN:
        raise RuntimeError(
            "META_ACCESS_TOKEN environment "
            "variable is not configured."
        )

    if INSIGHT_LOOKBACK_DAYS < 1:
        raise RuntimeError(
            "INSIGHT_LOOKBACK_DAYS "
            "must be >= 1."
        )


# ============================================================
# HELPERS
# ============================================================

def safe_string(value):

    if value is None:
        return None

    return str(value)


def safe_int(value):

    try:
        return int(value)

    except (
        TypeError,
        ValueError,
    ):
        return 0


def safe_float(value):

    try:
        return float(value)

    except (
        TypeError,
        ValueError,
    ):
        return 0.0


def to_decimal(value):

    if pd.isna(value):
        return Decimal("0")

    return (
        Decimal(str(value))
        .quantize(
            Decimal("0.000001"),
            rounding=ROUND_HALF_UP,
        )
    )


def to_nullable_decimal(value):

    if value is None or pd.isna(value):
        return None

    text = str(value).strip()

    if text == "":
        return None

    return (
        Decimal(text)
        .quantize(
            Decimal("0.000001"),
            rounding=ROUND_HALF_UP,
        )
    )


def get_action_value(
    actions,
    action_type,
):

    if not actions:
        return 0

    total = 0.0

    for action in actions:

        if (
            action.get("action_type")
            == action_type
        ):
            total += safe_float(
                action.get(
                    "value",
                    0,
                )
            )

    return int(round(total))


# ============================================================
# META API
# ============================================================

def meta_get(
    url,
    params=None,
    max_retries=5,
):

    request_params = (
        dict(params)
        if params
        else {}
    )

    if "access_token=" not in url:
        request_params[
            "access_token"
        ] = META_ACCESS_TOKEN

    for attempt in range(
        1,
        max_retries + 1,
    ):

        try:

            response = requests.get(
                url,
                params=request_params,
                timeout=90,
            )

            try:
                payload = response.json()

            except ValueError:
                payload = None

            if response.ok:

                if (
                    isinstance(
                        payload,
                        dict,
                    )
                    and "error" in payload
                ):
                    raise RuntimeError(
                        "Meta API error: "
                        f"{payload['error']}"
                    )

                return payload

            if (
                isinstance(
                    payload,
                    dict,
                )
                and "error" in payload
            ):

                error = payload["error"]

                error_text = (
                    "Meta API error | "
                    f"HTTP={response.status_code} | "
                    f"code={error.get('code')} | "
                    f"subcode="
                    f"{error.get('error_subcode')} | "
                    f"message="
                    f"{error.get('message')}"
                )

            else:

                error_text = (
                    f"HTTP "
                    f"{response.status_code}: "
                    f"{response.text[:500]}"
                )

            if (
                400
                <= response.status_code
                < 500
                and response.status_code
                != 429
            ):
                raise RuntimeError(
                    error_text
                )

            raise requests.HTTPError(
                error_text,
                response=response,
            )

        except (
            requests.ConnectionError,
            requests.Timeout,
            requests.HTTPError,
        ) as exc:

            if attempt >= max_retries:
                raise RuntimeError(
                    "Meta API request failed "
                    f"after {max_retries} attempts: "
                    f"{exc}"
                ) from exc

            wait_seconds = min(
                2 ** attempt,
                60,
            )

            logger.warning(
                "Meta request failed "
                "(attempt %s/%s): %s. "
                "Retrying in %s seconds.",
                attempt,
                max_retries,
                exc,
                wait_seconds,
            )

            time.sleep(
                wait_seconds
            )

    raise RuntimeError(
        "Unexpected Meta API failure."
    )


def fetch_paginated(
    url,
    params=None,
):

    output = []

    page = 1

    response = meta_get(
        url,
        params,
    )

    while True:

        data = response.get(
            "data",
            [],
        )

        output.extend(data)

        logger.info(
            "Page %s: %s rows",
            page,
            len(data),
        )

        next_url = (
            response
            .get("paging", {})
            .get("next")
        )

        if not next_url:
            break

        response = meta_get(
            next_url
        )

        page += 1

    return output


# ============================================================
# CAMPAIGNS
# ============================================================

def extract_campaigns(
    business,
    ad_account_id,
):

    logger.info(
        "Extracting campaigns - %s",
        business,
    )

    url = (
        f"{META_BASE_URL}/"
        f"act_{ad_account_id}/campaigns"
    )

    params = {
        "fields": ",".join([
            "id",
            "name",
            "status",
            "effective_status",
            "created_time",
            "updated_time",
        ]),
        "limit": 500,
    }

    rows = fetch_paginated(
        url,
        params,
    )

    output = []

    for row in rows:

        if not row.get("id"):
            continue

        output.append({
            "ad_account_id":
                safe_string(
                    ad_account_id
                ),

            "business":
                business,

            "campaign_id":
                safe_string(
                    row.get("id")
                ),

            "campaign_name":
                row.get("name"),

            "status":
                row.get("status"),

            "effective_status":
                row.get(
                    "effective_status"
                ),

            "created_time":
                row.get(
                    "created_time"
                ),

            "updated_time":
                row.get(
                    "updated_time"
                ),

            "etl_loaded_at":
                RUN_TIMESTAMP,
        })

    logger.info(
        "%s campaigns extracted: %s",
        business,
        len(output),
    )

    return output


# ============================================================
# ADSETS
# ============================================================

def extract_adsets(
    business,
    ad_account_id,
):

    logger.info(
        "Extracting adsets - %s",
        business,
    )

    url = (
        f"{META_BASE_URL}/"
        f"act_{ad_account_id}/adsets"
    )

    params = {
        "fields": ",".join([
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
            "budget_remaining",
        ]),
        "limit": 500,
    }

    rows = fetch_paginated(
        url,
        params,
    )

    output = []

    for row in rows:

        if not row.get("id"):
            continue

        output.append({
            "ad_account_id":
                safe_string(
                    ad_account_id
                ),

            "business":
                business,

            "campaign_id":
                safe_string(
                    row.get(
                        "campaign_id"
                    )
                ),

            "adset_id":
                safe_string(
                    row.get("id")
                ),

            "adset_name":
                row.get("name"),

            "status":
                row.get("status"),

            "effective_status":
                row.get(
                    "effective_status"
                ),

            "created_time":
                row.get(
                    "created_time"
                ),

            "updated_time":
                row.get(
                    "updated_time"
                ),

            "start_time":
                row.get(
                    "start_time"
                ),

            "end_time":
                row.get(
                    "end_time"
                ),

            "daily_budget":
                row.get(
                    "daily_budget"
                ),

            "lifetime_budget":
                row.get(
                    "lifetime_budget"
                ),

            "budget_remaining":
                row.get(
                    "budget_remaining"
                ),

            "etl_loaded_at":
                RUN_TIMESTAMP,
        })

    logger.info(
        "%s adsets extracted: %s",
        business,
        len(output),
    )

    return output


# ============================================================
# ADS
# ============================================================

def extract_ads(
    business,
    ad_account_id,
):

    logger.info(
        "Extracting ads - %s",
        business,
    )

    url = (
        f"{META_BASE_URL}/"
        f"act_{ad_account_id}/ads"
    )

    params = {
        "fields": ",".join([
            "id",
            "name",
            "campaign_id",
            "adset_id",
            "status",
            "effective_status",
            "created_time",
            "updated_time",
        ]),
        "limit": 500,
    }

    rows = fetch_paginated(
        url,
        params,
    )

    output = []

    for row in rows:

        if not row.get("id"):
            continue

        output.append({
            "ad_account_id":
                safe_string(
                    ad_account_id
                ),

            "business":
                business,

            "campaign_id":
                safe_string(
                    row.get(
                        "campaign_id"
                    )
                ),

            "adset_id":
                safe_string(
                    row.get(
                        "adset_id"
                    )
                ),

            "ad_id":
                safe_string(
                    row.get("id")
                ),

            "ad_name":
                row.get("name"),

            "status":
                row.get("status"),

            "effective_status":
                row.get(
                    "effective_status"
                ),

            "created_time":
                row.get(
                    "created_time"
                ),

            "updated_time":
                row.get(
                    "updated_time"
                ),

            "etl_loaded_at":
                RUN_TIMESTAMP,
        })

    logger.info(
        "%s ads extracted: %s",
        business,
        len(output),
    )

    return output


# ============================================================
# INSIGHTS
# ============================================================

def extract_insights(
    business,
    ad_account_id,
):

    logger.info(
        "Extracting insights - %s "
        "(%s to %s)",
        business,
        INSIGHT_START_DATE,
        INSIGHT_END_DATE,
    )

    url = (
        f"{META_BASE_URL}/"
        f"act_{ad_account_id}/insights"
    )

    time_range = json.dumps({
        "since":
            str(
                INSIGHT_START_DATE
            ),

        "until":
            str(
                INSIGHT_END_DATE
            ),
    })

    params = {
        "level": "ad",

        "fields": ",".join([
            "account_id",
            "campaign_id",
            "adset_id",
            "ad_id",
            "impressions",
            "reach",
            "clicks",
            "spend",
            "actions",
            "date_start",
        ]),

        "time_range":
            time_range,

        "time_increment":
            1,

        "limit":
            500,
    }

    rows = fetch_paginated(
        url,
        params,
    )

    output = []

    for row in rows:

        if not row.get("ad_id"):
            continue

        output.append({
            "date":
                row.get(
                    "date_start"
                ),

            "ad_account_id":
                safe_string(
                    row.get(
                        "account_id",
                        ad_account_id,
                    )
                ),

            "business":
                business,

            "campaign_id":
                safe_string(
                    row.get(
                        "campaign_id"
                    )
                ),

            "adset_id":
                safe_string(
                    row.get(
                        "adset_id"
                    )
                ),

            "ad_id":
                safe_string(
                    row.get(
                        "ad_id"
                    )
                ),

            "spend":
                safe_float(
                    row.get(
                        "spend",
                        0,
                    )
                ),

            "impressions":
                safe_int(
                    row.get(
                        "impressions",
                        0,
                    )
                ),

            "reach":
                safe_int(
                    row.get(
                        "reach",
                        0,
                    )
                ),

            "clicks":
                safe_int(
                    row.get(
                        "clicks",
                        0,
                    )
                ),

            "leads":
                get_action_value(
                    row.get(
                        "actions",
                        [],
                    ),
                    LEAD_ACTION_TYPE,
                ),

            "created_at":
                RUN_TIMESTAMP,

            "updated_at":
                RUN_TIMESTAMP,
        })

    logger.info(
        "%s insights extracted: %s",
        business,
        len(output),
    )

    return output


# ============================================================
# NORMALIZATION
# ============================================================

def normalize_master_dataframe(
    dataframe,
):

    for column in [
        "created_time",
        "updated_time",
        "etl_loaded_at",
    ]:

        dataframe[column] = (
            pd.to_datetime(
                dataframe[column],
                utc=True,
                errors="raise",
            )
        )

    return dataframe


def normalize_adset_dataframe(
    dataframe,
):

    for column in [
        "created_time",
        "updated_time",
        "start_time",
        "end_time",
        "etl_loaded_at",
    ]:

        dataframe[column] = (
            pd.to_datetime(
                dataframe[column],
                utc=True,
                errors="coerce",
            )
        )

    for column in [
        "daily_budget",
        "lifetime_budget",
        "budget_remaining",
    ]:

        dataframe[column] = (
            dataframe[column]
            .apply(to_nullable_decimal)
        )

    return dataframe


def normalize_insights_dataframe(
    dataframe,
):

    dataframe["date"] = (
        pd.to_datetime(
            dataframe["date"],
            errors="raise",
        )
        .dt.date
    )

    string_columns = [
        "ad_account_id",
        "business",
        "campaign_id",
        "adset_id",
        "ad_id",
    ]

    for column in string_columns:

        dataframe[column] = (
            dataframe[column]
            .astype("string")
        )

    integer_columns = [
        "impressions",
        "reach",
        "clicks",
        "leads",
    ]

    for column in integer_columns:

        dataframe[column] = (
            pd.to_numeric(
                dataframe[column],
                errors="raise",
            )
            .astype("int64")
        )

    dataframe["spend"] = (
        dataframe["spend"]
        .apply(to_decimal)
    )

    for column in [
        "created_at",
        "updated_at",
    ]:

        dataframe[column] = (
            pd.to_datetime(
                dataframe[column],
                utc=True,
                errors="raise",
            )
        )

    return dataframe


# ============================================================
# PRE-LOAD VALIDATION
# ============================================================

def validate_dataframe(
    name,
    dataframe,
    key_columns,
):

    if dataframe.empty:

        raise RuntimeError(
            f"{name} extraction returned "
            "zero rows."
        )

    duplicate_count = (
        dataframe
        .duplicated(
            subset=key_columns
        )
        .sum()
    )

    null_count = (
        dataframe[
            key_columns
        ]
        .isna()
        .any(axis=1)
        .sum()
    )

    logger.info(
        "%s validation | "
        "rows=%s | duplicates=%s | "
        "null_keys=%s",
        name,
        len(dataframe),
        duplicate_count,
        null_count,
    )

    if duplicate_count > 0:

        raise RuntimeError(
            f"{name}: duplicate keys "
            "detected."
        )

    if null_count > 0:

        raise RuntimeError(
            f"{name}: NULL keys detected."
        )


def validate_api_relationships(
    campaigns,
    adsets,
    ads,
    insights,
):

    campaign_keys = (
        campaigns[
            [
                "ad_account_id",
                "campaign_id",
            ]
        ]
        .drop_duplicates()
    )

    adset_check = (
        adsets.merge(
            campaign_keys,
            how="left",
            on=[
                "ad_account_id",
                "campaign_id",
            ],
            indicator=True,
        )
    )

    missing_adset_campaign = (
        adset_check[
            adset_check["_merge"]
            == "left_only"
        ]
    )

    adset_keys = (
        adsets[
            [
                "ad_account_id",
                "adset_id",
            ]
        ]
        .drop_duplicates()
    )

    ad_check = (
        ads.merge(
            adset_keys,
            how="left",
            on=[
                "ad_account_id",
                "adset_id",
            ],
            indicator=True,
        )
    )

    missing_ad_adset = (
        ad_check[
            ad_check["_merge"]
            == "left_only"
        ]
    )

    ad_keys = (
        ads[
            [
                "ad_account_id",
                "ad_id",
            ]
        ]
        .drop_duplicates()
    )

    insight_check = (
        insights.merge(
            ad_keys,
            how="left",
            on=[
                "ad_account_id",
                "ad_id",
            ],
            indicator=True,
        )
    )

    missing_insight_ad = (
        insight_check[
            insight_check["_merge"]
            == "left_only"
        ]
    )

    logger.info(
        "API relationships | "
        "adset->campaign=%s | "
        "ad->adset=%s | "
        "insight->ad=%s",
        len(missing_adset_campaign),
        len(missing_ad_adset),
        len(missing_insight_ad),
    )

    if (
        len(missing_adset_campaign) > 0
        or len(missing_ad_adset) > 0
        or len(missing_insight_ad) > 0
    ):

        raise RuntimeError(
            "API relationship validation failed."
        )


# ============================================================
# BIGQUERY SCHEMAS
# ============================================================

CAMPAIGN_SCHEMA = [
    bigquery.SchemaField(
        "ad_account_id",
        "STRING",
        mode="REQUIRED",
    ),
    bigquery.SchemaField(
        "business",
        "STRING",
    ),
    bigquery.SchemaField(
        "campaign_id",
        "STRING",
        mode="REQUIRED",
    ),
    bigquery.SchemaField(
        "campaign_name",
        "STRING",
    ),
    bigquery.SchemaField(
        "status",
        "STRING",
    ),
    bigquery.SchemaField(
        "effective_status",
        "STRING",
    ),
    bigquery.SchemaField(
        "created_time",
        "TIMESTAMP",
    ),
    bigquery.SchemaField(
        "updated_time",
        "TIMESTAMP",
    ),
    bigquery.SchemaField(
        "etl_loaded_at",
        "TIMESTAMP",
    ),
]


ADSET_SCHEMA = [
    bigquery.SchemaField(
        "ad_account_id",
        "STRING",
        mode="REQUIRED",
    ),
    bigquery.SchemaField(
        "business",
        "STRING",
    ),
    bigquery.SchemaField(
        "campaign_id",
        "STRING",
    ),
    bigquery.SchemaField(
        "adset_id",
        "STRING",
        mode="REQUIRED",
    ),
    bigquery.SchemaField(
        "adset_name",
        "STRING",
    ),
    bigquery.SchemaField(
        "status",
        "STRING",
    ),
    bigquery.SchemaField(
        "effective_status",
        "STRING",
    ),
    bigquery.SchemaField(
        "created_time",
        "TIMESTAMP",
    ),
    bigquery.SchemaField(
        "updated_time",
        "TIMESTAMP",
    ),
    bigquery.SchemaField(
        "start_time",
        "TIMESTAMP",
    ),
    bigquery.SchemaField(
        "end_time",
        "TIMESTAMP",
    ),
    bigquery.SchemaField(
        "daily_budget",
        "NUMERIC",
    ),
    bigquery.SchemaField(
        "lifetime_budget",
        "NUMERIC",
    ),
    bigquery.SchemaField(
        "budget_remaining",
        "NUMERIC",
    ),
    bigquery.SchemaField(
        "etl_loaded_at",
        "TIMESTAMP",
    ),
]


AD_SCHEMA = [
    bigquery.SchemaField(
        "ad_account_id",
        "STRING",
        mode="REQUIRED",
    ),
    bigquery.SchemaField(
        "business",
        "STRING",
    ),
    bigquery.SchemaField(
        "campaign_id",
        "STRING",
    ),
    bigquery.SchemaField(
        "adset_id",
        "STRING",
    ),
    bigquery.SchemaField(
        "ad_id",
        "STRING",
        mode="REQUIRED",
    ),
    bigquery.SchemaField(
        "ad_name",
        "STRING",
    ),
    bigquery.SchemaField(
        "status",
        "STRING",
    ),
    bigquery.SchemaField(
        "effective_status",
        "STRING",
    ),
    bigquery.SchemaField(
        "created_time",
        "TIMESTAMP",
    ),
    bigquery.SchemaField(
        "updated_time",
        "TIMESTAMP",
    ),
    bigquery.SchemaField(
        "etl_loaded_at",
        "TIMESTAMP",
    ),
]


INSIGHT_SCHEMA = [
    bigquery.SchemaField(
        "date",
        "DATE",
        mode="REQUIRED",
    ),
    bigquery.SchemaField(
        "ad_account_id",
        "STRING",
        mode="REQUIRED",
    ),
    bigquery.SchemaField(
        "business",
        "STRING",
    ),
    bigquery.SchemaField(
        "campaign_id",
        "STRING",
    ),
    bigquery.SchemaField(
        "adset_id",
        "STRING",
    ),
    bigquery.SchemaField(
        "ad_id",
        "STRING",
        mode="REQUIRED",
    ),
    bigquery.SchemaField(
        "spend",
        "NUMERIC",
    ),
    bigquery.SchemaField(
        "impressions",
        "INTEGER",
    ),
    bigquery.SchemaField(
        "reach",
        "INTEGER",
    ),
    bigquery.SchemaField(
        "clicks",
        "INTEGER",
    ),
    bigquery.SchemaField(
        "leads",
        "INTEGER",
    ),
    bigquery.SchemaField(
        "created_at",
        "TIMESTAMP",
    ),
    bigquery.SchemaField(
        "updated_at",
        "TIMESTAMP",
    ),
]


# ============================================================
# STAGING
# ============================================================

def load_staging(
    dataframe,
    table_id,
    schema,
):

    logger.info(
        "Loading staging %s | rows=%s",
        table_id,
        len(dataframe),
    )

    job_config = (
        bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=(
                bigquery
                .WriteDisposition
                .WRITE_TRUNCATE
            ),
        )
    )

    job = (
        client
        .load_table_from_dataframe(
            dataframe,
            table_id,
            job_config=job_config,
        )
    )

    job.result()

    table = client.get_table(
        table_id
    )

    if table.num_rows != len(dataframe):

        raise RuntimeError(
            f"Staging row mismatch for "
            f"{table_id}. "
            f"Expected={len(dataframe)}, "
            f"Actual={table.num_rows}"
        )

    logger.info(
        "Staging loaded: %s rows",
        table.num_rows,
    )


# ============================================================
# MERGE CAMPAIGNS
# ============================================================

def merge_campaigns():

    query = f"""
    MERGE `{CAMPAIGN_TABLE}` AS T

    USING `{STAGING_CAMPAIGN_TABLE}` AS S

    ON
        T.ad_account_id = S.ad_account_id
        AND T.campaign_id = S.campaign_id

    WHEN MATCHED THEN
        UPDATE SET
            T.business = S.business,
            T.campaign_name = S.campaign_name,
            T.status = S.status,
            T.effective_status = S.effective_status,
            T.created_time = S.created_time,
            T.updated_time = S.updated_time,
            T.etl_loaded_at = S.etl_loaded_at

    WHEN NOT MATCHED THEN
        INSERT (
            ad_account_id,
            business,
            campaign_id,
            campaign_name,
            campaign_type,
            status,
            effective_status,
            created_time,
            updated_time,
            etl_loaded_at
        )

        VALUES (
            S.ad_account_id,
            S.business,
            S.campaign_id,
            S.campaign_name,
            NULL,
            S.status,
            S.effective_status,
            S.created_time,
            S.updated_time,
            S.etl_loaded_at
        )
    """

    client.query(
        query
    ).result()

    logger.info(
        "Campaign MERGE completed."
    )


# ============================================================
# MERGE ADSETS
# ============================================================

def merge_adsets():

    query = f"""
    MERGE `{ADSET_TABLE}` AS T

    USING `{STAGING_ADSET_TABLE}` AS S

    ON
        T.ad_account_id = S.ad_account_id
        AND T.adset_id = S.adset_id

    WHEN MATCHED THEN
        UPDATE SET
            T.business = S.business,
            T.campaign_id = S.campaign_id,
            T.adset_name = S.adset_name,
            T.status = S.status,
            T.effective_status = S.effective_status,
            T.created_time = S.created_time,
            T.updated_time = S.updated_time,
            T.start_time = S.start_time,
            T.end_time = S.end_time,
            T.daily_budget = S.daily_budget,
            T.lifetime_budget = S.lifetime_budget,
            T.budget_remaining = S.budget_remaining,
            T.etl_loaded_at = S.etl_loaded_at

    WHEN NOT MATCHED THEN
        INSERT (
            ad_account_id,
            business,
            campaign_id,
            adset_id,
            adset_name,
            status,
            effective_status,
            created_time,
            updated_time,
            start_time,
            end_time,
            daily_budget,
            lifetime_budget,
            budget_remaining,
            etl_loaded_at
        )

        VALUES (
            S.ad_account_id,
            S.business,
            S.campaign_id,
            S.adset_id,
            S.adset_name,
            S.status,
            S.effective_status,
            S.created_time,
            S.updated_time,
            S.start_time,
            S.end_time,
            S.daily_budget,
            S.lifetime_budget,
            S.budget_remaining,
            S.etl_loaded_at
        )
    """

    client.query(
        query
    ).result()

    logger.info(
        "Adset MERGE completed."
    )


# ============================================================
# MERGE ADS
# ============================================================

def merge_ads():

    query = f"""
    MERGE `{AD_TABLE}` AS T

    USING `{STAGING_AD_TABLE}` AS S

    ON
        T.ad_account_id = S.ad_account_id
        AND T.ad_id = S.ad_id

    WHEN MATCHED THEN
        UPDATE SET
            T.business = S.business,
            T.campaign_id = S.campaign_id,
            T.adset_id = S.adset_id,
            T.ad_name = S.ad_name,
            T.status = S.status,
            T.effective_status = S.effective_status,
            T.created_time = S.created_time,
            T.updated_time = S.updated_time,
            T.etl_loaded_at = S.etl_loaded_at

    WHEN NOT MATCHED THEN
        INSERT (
            ad_account_id,
            business,
            campaign_id,
            adset_id,
            ad_id,
            ad_name,
            status,
            effective_status,
            created_time,
            updated_time,
            etl_loaded_at
        )

        VALUES (
            S.ad_account_id,
            S.business,
            S.campaign_id,
            S.adset_id,
            S.ad_id,
            S.ad_name,
            S.status,
            S.effective_status,
            S.created_time,
            S.updated_time,
            S.etl_loaded_at
        )
    """

    client.query(
        query
    ).result()

    logger.info(
        "Ad MERGE completed."
    )


# ============================================================
# MERGE INSIGHTS
# ============================================================

def merge_insights():

    query = f"""
    MERGE `{INSIGHTS_TABLE}` AS T

    USING `{STAGING_INSIGHTS_TABLE}` AS S

    ON
        T.date = S.date
        AND T.ad_account_id = S.ad_account_id
        AND T.ad_id = S.ad_id

    WHEN MATCHED THEN
        UPDATE SET
            T.business = S.business,
            T.campaign_id = S.campaign_id,
            T.adset_id = S.adset_id,
            T.spend = S.spend,
            T.impressions = S.impressions,
            T.reach = S.reach,
            T.clicks = S.clicks,
            T.leads = S.leads,
            T.updated_at = S.updated_at

    WHEN NOT MATCHED THEN
        INSERT (
            date,
            ad_account_id,
            business,
            campaign_id,
            adset_id,
            ad_id,
            spend,
            impressions,
            reach,
            clicks,
            leads,
            created_at,
            updated_at
        )

        VALUES (
            S.date,
            S.ad_account_id,
            S.business,
            S.campaign_id,
            S.adset_id,
            S.ad_id,
            S.spend,
            S.impressions,
            S.reach,
            S.clicks,
            S.leads,
            S.created_at,
            S.updated_at
        )
    """

    client.query(
        query
    ).result()

    logger.info(
        "Insight MERGE completed."
    )


# ============================================================
# ADSET BUDGET DAILY SNAPSHOT
# ============================================================

def merge_adset_budget_snapshot():

    logger.info(
        "Creating daily adset budget snapshot."
    )

    query = f"""
    MERGE `{ADSET_BUDGET_SNAPSHOT_TABLE}` AS T

    USING (
        SELECT
            CURRENT_DATE('Asia/Jakarta')
                AS snapshot_date,

            s.ad_account_id,
            s.business,
            s.campaign_id,
            c.campaign_name,
            s.adset_id,
            s.adset_name,
            s.start_time,
            s.end_time,
            s.daily_budget,
            s.lifetime_budget,
            s.budget_remaining,

            CASE
                WHEN COALESCE(
                    s.daily_budget,
                    NUMERIC '0'
                ) > 0
                    THEN s.daily_budget

                WHEN COALESCE(
                    s.lifetime_budget,
                    NUMERIC '0'
                ) > 0
                    THEN s.lifetime_budget

                ELSE NULL
            END AS ad_set_budget,

            CASE
                WHEN COALESCE(
                    s.daily_budget,
                    NUMERIC '0'
                ) > 0
                    THEN 'Daily'

                WHEN COALESCE(
                    s.lifetime_budget,
                    NUMERIC '0'
                ) > 0
                    THEN 'Lifetime'

                ELSE 'Using campaign budget'
            END AS ad_set_budget_type,

            CURRENT_TIMESTAMP()
                AS snapshot_at

        FROM `{STAGING_ADSET_TABLE}` AS s

        LEFT JOIN `{CAMPAIGN_TABLE}` AS c
            ON s.ad_account_id =
                c.ad_account_id
           AND s.campaign_id =
                c.campaign_id

        WHERE s.business IN (
            'ESC',
            'ESL'
        )
    ) AS S

    ON
        T.snapshot_date = S.snapshot_date
        AND T.ad_account_id =
            S.ad_account_id
        AND T.adset_id =
            S.adset_id

    WHEN MATCHED THEN
        UPDATE SET
            T.business =
                S.business,

            T.campaign_id =
                S.campaign_id,

            T.campaign_name =
                S.campaign_name,

            T.adset_name =
                S.adset_name,

            T.start_time =
                S.start_time,

            T.end_time =
                S.end_time,

            T.daily_budget =
                S.daily_budget,

            T.lifetime_budget =
                S.lifetime_budget,

            T.budget_remaining =
                S.budget_remaining,

            T.ad_set_budget =
                S.ad_set_budget,

            T.ad_set_budget_type =
                S.ad_set_budget_type,

            T.snapshot_at =
                S.snapshot_at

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

    client.query(
        query
    ).result()

    logger.info(
        "Adset budget snapshot MERGE completed."
    )


def validate_adset_budget_snapshot():

    logger.info(
        "Validating daily adset budget snapshot."
    )

    query = f"""
    WITH expected AS (

        SELECT
            business,
            COUNT(*) AS expected_rows,
            COUNT(DISTINCT adset_id)
                AS expected_unique_adsets

        FROM `{STAGING_ADSET_TABLE}`

        WHERE business IN (
            'ESC',
            'ESL'
        )

        GROUP BY business
    ),

    actual AS (

        SELECT
            business,
            COUNT(*) AS actual_rows,
            COUNT(DISTINCT adset_id)
                AS actual_unique_adsets,

            COUNTIF(
                ad_set_budget_type = 'Daily'
            ) AS daily_budget,

            COUNTIF(
                ad_set_budget_type = 'Lifetime'
            ) AS lifetime_budget,

            COUNTIF(
                ad_set_budget_type =
                    'Using campaign budget'
            ) AS campaign_budget

        FROM `{ADSET_BUDGET_SNAPSHOT_TABLE}`

        WHERE
            snapshot_date =
                CURRENT_DATE(
                    'Asia/Jakarta'
                )

            AND business IN (
                'ESC',
                'ESL'
            )

        GROUP BY business
    )

    SELECT
        e.business,
        e.expected_rows,
        COALESCE(
            a.actual_rows,
            0
        ) AS actual_rows,

        e.expected_unique_adsets,

        COALESCE(
            a.actual_unique_adsets,
            0
        ) AS actual_unique_adsets,

        COALESCE(
            a.daily_budget,
            0
        ) AS daily_budget,

        COALESCE(
            a.lifetime_budget,
            0
        ) AS lifetime_budget,

        COALESCE(
            a.campaign_budget,
            0
        ) AS campaign_budget

    FROM expected AS e

    LEFT JOIN actual AS a
        USING (business)

    ORDER BY
        e.business
    """

    result = (
        client
        .query(query)
        .to_dataframe()
    )

    if result.empty:

        raise RuntimeError(
            "Adset budget snapshot "
            "validation returned zero rows."
        )

    logger.info(
        "Adset budget snapshot validation:\n%s",
        result.to_string(
            index=False
        ),
    )

    for row in result.itertuples(
        index=False
    ):

        if (
            int(row.expected_rows)
            != int(row.actual_rows)
        ):
            raise RuntimeError(
                "Adset budget snapshot row "
                f"count mismatch for "
                f"{row.business}. "
                f"Expected="
                f"{row.expected_rows}, "
                f"Actual="
                f"{row.actual_rows}"
            )

        if (
            int(row.expected_unique_adsets)
            != int(
                row.actual_unique_adsets
            )
        ):
            raise RuntimeError(
                "Adset budget snapshot "
                "unique adset mismatch for "
                f"{row.business}."
            )

        classified_total = (
            int(row.daily_budget)
            + int(row.lifetime_budget)
            + int(row.campaign_budget)
        )

        if (
            classified_total
            != int(row.actual_rows)
        ):
            raise RuntimeError(
                "Adset budget snapshot "
                "classification mismatch for "
                f"{row.business}. "
                f"Rows={row.actual_rows}, "
                f"Classified="
                f"{classified_total}"
            )

    logger.info(
        "Adset budget snapshot validation: PASS"
    )


# ============================================================
# POST-LOAD DUPLICATE VALIDATION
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

            GROUP BY
                ad_account_id,
                campaign_id

            HAVING COUNT(*) > 1
        )

        UNION ALL

        SELECT
            COUNT(*) AS duplicate_groups

        FROM (
            SELECT
                ad_account_id,
                adset_id

            FROM `{ADSET_TABLE}`

            GROUP BY
                ad_account_id,
                adset_id

            HAVING COUNT(*) > 1
        )

        UNION ALL

        SELECT
            COUNT(*) AS duplicate_groups

        FROM (
            SELECT
                ad_account_id,
                ad_id

            FROM `{AD_TABLE}`

            GROUP BY
                ad_account_id,
                ad_id

            HAVING COUNT(*) > 1
        )

        UNION ALL

        SELECT
            COUNT(*) AS duplicate_groups

        FROM (
            SELECT
                date,
                ad_account_id,
                ad_id

            FROM `{INSIGHTS_TABLE}`

            GROUP BY
                date,
                ad_account_id,
                ad_id

            HAVING COUNT(*) > 1
        )
    )
    """

    result = (
        client
        .query(query)
        .to_dataframe()
    )

    duplicate_groups = int(
        result[
            "duplicate_groups"
        ]
        .fillna(0)
        .iloc[0]
    )

    if duplicate_groups != 0:

        raise RuntimeError(
            "Production duplicate "
            "validation failed: "
            f"{duplicate_groups} "
            "duplicate groups."
        )

    logger.info(
        "Production duplicate validation: PASS"
    )


# ============================================================
# POST-LOAD RELATIONSHIP VALIDATION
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
        ON
            i.ad_account_id =
                c.ad_account_id
            AND i.campaign_id =
                c.campaign_id

    LEFT JOIN `{ADSET_TABLE}` AS s
        ON
            i.ad_account_id =
                s.ad_account_id
            AND i.adset_id =
                s.adset_id

    LEFT JOIN `{AD_TABLE}` AS a
        ON
            i.ad_account_id =
                a.ad_account_id
            AND i.ad_id =
                a.ad_id
    """

    result = (
        client
        .query(query)
        .to_dataframe()
    )

    missing_campaign = int(
        result[
            "missing_campaign"
        ].iloc[0]
    )

    missing_adset = int(
        result[
            "missing_adset"
        ].iloc[0]
    )

    missing_ad = int(
        result[
            "missing_ad"
        ].iloc[0]
    )

    logger.info(
        "Production relationships | "
        "campaign=%s | adset=%s | ad=%s",
        missing_campaign,
        missing_adset,
        missing_ad,
    )

    if (
        missing_campaign != 0
        or missing_adset != 0
        or missing_ad != 0
    ):

        raise RuntimeError(
            "Production relationship "
            "validation failed."
        )


# ============================================================
# STAGING VS PRODUCTION LOOKBACK
# ============================================================

def validate_insight_snapshot():

    query = f"""
    WITH

    staging AS (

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

        GROUP BY business
    )

    SELECT

        s.business,

        s.row_count =
            p.row_count
            AS row_count_match,

        s.spend =
            p.spend
            AS spend_match,

        s.impressions =
            p.impressions
            AS impressions_match,

        s.reach =
            p.reach
            AS reach_match,

        s.clicks =
            p.clicks
            AS clicks_match,

        s.leads =
            p.leads
            AS leads_match

    FROM staging AS s

    LEFT JOIN production AS p
        USING (business)

    ORDER BY s.business
    """

    result = (
        client
        .query(query)
        .to_dataframe()
    )

    match_columns = [
        "row_count_match",
        "spend_match",
        "impressions_match",
        "reach_match",
        "clicks_match",
        "leads_match",
    ]

    passed = (
        result[
            match_columns
        ]
        .fillna(False)
        .all()
        .all()
    )

    if not passed:

        logger.error(
            "Insight snapshot mismatch:\n%s",
            result.to_string(
                index=False
            ),
        )

        raise RuntimeError(
            "Insight staging vs production "
            "validation failed."
        )

    logger.info(
        "Insight staging vs production: PASS"
    )


# ============================================================
# FRESHNESS
# ============================================================

def log_freshness():

    query = f"""
    SELECT
        business,
        MIN(date) AS min_date,
        MAX(date) AS max_date,
        COUNT(*) AS row_count

    FROM `{INSIGHTS_TABLE}`

    WHERE business IN (
        'ESC',
        'ESL'
    )

    GROUP BY business

    ORDER BY business
    """

    result = (
        client
        .query(query)
        .to_dataframe()
    )

    logger.info(
        "Insights freshness:\n%s",
        result.to_string(
            index=False
        ),
    )


# ============================================================
# EXTRACT ALL DATA
# ============================================================

def extract_all():

    campaigns = []
    adsets = []
    ads = []
    insights = []

    for (
        business,
        ad_account_id,
    ) in ACCOUNT_MAP.items():

        campaigns.extend(
            extract_campaigns(
                business,
                ad_account_id,
            )
        )

        adsets.extend(
            extract_adsets(
                business,
                ad_account_id,
            )
        )

        ads.extend(
            extract_ads(
                business,
                ad_account_id,
            )
        )

        insights.extend(
            extract_insights(
                business,
                ad_account_id,
            )
        )

    return (
        pd.DataFrame(campaigns),
        pd.DataFrame(adsets),
        pd.DataFrame(ads),
        pd.DataFrame(insights),
    )


# ============================================================
# MAIN
# ============================================================

def main():

    logger.info(
        "========================================"
    )

    logger.info(
        "META ADS ETL START"
    )

    logger.info(
        "========================================"
    )

    logger.info(
        "Run timestamp: %s",
        RUN_TIMESTAMP,
    )

    logger.info(
        "Project: %s",
        PROJECT_ID,
    )

    logger.info(
        "Dataset: %s",
        DATASET_ID,
    )

    logger.info(
        "Meta API version: %s",
        META_API_VERSION,
    )

    logger.info(
        "Insight range: %s -> %s",
        INSIGHT_START_DATE,
        INSIGHT_END_DATE,
    )

    validate_environment()

    # --------------------------------------------------------
    # EXTRACT
    # --------------------------------------------------------

    (
        campaigns,
        adsets,
        ads,
        insights,
    ) = extract_all()

    logger.info(
        "Extraction completed | "
        "campaigns=%s | "
        "adsets=%s | "
        "ads=%s | "
        "insights=%s",
        len(campaigns),
        len(adsets),
        len(ads),
        len(insights),
    )

    # --------------------------------------------------------
    # NORMALIZE
    # --------------------------------------------------------

    campaigns = (
        normalize_master_dataframe(
            campaigns
        )
    )

    adsets = (
        normalize_adset_dataframe(
            adsets
        )
    )

    ads = (
        normalize_master_dataframe(
            ads
        )
    )

    insights = (
        normalize_insights_dataframe(
            insights
        )
    )

    # --------------------------------------------------------
    # PRE-LOAD VALIDATION
    # --------------------------------------------------------

    validate_dataframe(
        "campaigns",
        campaigns,
        [
            "ad_account_id",
            "campaign_id",
        ],
    )

    validate_dataframe(
        "adsets",
        adsets,
        [
            "ad_account_id",
            "campaign_id",
            "adset_id",
        ],
    )

    validate_dataframe(
        "ads",
        ads,
        [
            "ad_account_id",
            "campaign_id",
            "adset_id",
            "ad_id",
        ],
    )

    validate_dataframe(
        "insights",
        insights,
        [
            "date",
            "ad_account_id",
            "campaign_id",
            "adset_id",
            "ad_id",
        ],
    )

    validate_api_relationships(
        campaigns,
        adsets,
        ads,
        insights,
    )

    logger.info(
        "Pre-load validation: PASS"
    )

    # --------------------------------------------------------
    # STAGING
    # --------------------------------------------------------

    load_staging(
        campaigns,
        STAGING_CAMPAIGN_TABLE,
        CAMPAIGN_SCHEMA,
    )

    load_staging(
        adsets,
        STAGING_ADSET_TABLE,
        ADSET_SCHEMA,
    )

    load_staging(
        ads,
        STAGING_AD_TABLE,
        AD_SCHEMA,
    )

    load_staging(
        insights,
        STAGING_INSIGHTS_TABLE,
        INSIGHT_SCHEMA,
    )

    logger.info(
        "All staging tables loaded."
    )

    # --------------------------------------------------------
    # PRODUCTION MERGES
    # --------------------------------------------------------

    merge_campaigns()
    merge_adsets()
    merge_ads()
    merge_insights()

    logger.info(
        "All production MERGEs completed."
    )

    # --------------------------------------------------------
    # DAILY BUDGET SNAPSHOT
    # --------------------------------------------------------

    merge_adset_budget_snapshot()

    validate_adset_budget_snapshot()

    # --------------------------------------------------------
    # POST-LOAD VALIDATION
    # --------------------------------------------------------

    validate_production_duplicates()

    validate_production_relationships()

    validate_insight_snapshot()

    log_freshness()

    # --------------------------------------------------------
    # SUCCESS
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
# ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:

        main()

    except Exception:

        logger.exception(
            "META ADS ETL FAILED"
        )

        sys.exit(1)