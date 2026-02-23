"""
Stage 1: Ingest UK food hygiene ratings into raw.food_ratings.

Downloads from the Food Standards Agency API, loads raw into PostgreSQL,
runs Quality Gate 1 with Great Expectations, and pushes metrics to Prometheus.
"""

import logging
import os
import time

import great_expectations as gx
import pandas as pd
import psycopg2
import requests
from great_expectations.core import ExpectationSuite
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway
from sqlalchemy import create_engine

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

DB_CONFIG = {
    "host": os.environ.get("DB_HOST", "postgres"),
    "port": int(os.environ.get("DB_PORT", "5432")),
    "dbname": os.environ.get("DB_NAME", "warehouse"),
    "user": os.environ.get("DB_USER", "pipeline"),
    "password": os.environ.get("DB_PASSWORD", "pipeline"),
}
PUSHGATEWAY_URL = os.environ.get("PUSHGATEWAY_URL", "pushgateway:9091")

FSA_API = "https://api.ratings.food.gov.uk/Establishments"
FSA_HEADERS = {"x-api-version": "2", "Accept": "application/json"}

# London boroughs — gives ~10k establishments with genuinely messy data
LOCAL_AUTHORITIES = [197, 70, 198, 244]  # Westminster, Camden, Southwark, Hackney


def _get_with_retry(url, params, headers, retries=3, timeout=60):
    """GET with exponential backoff."""
    for attempt in range(retries):
        try:
            resp = requests.get(url, params=params, headers=headers, timeout=timeout)
            resp.raise_for_status()
            return resp
        except requests.RequestException as e:
            if attempt == retries - 1:
                raise
            wait = 2 ** attempt
            log.warning("Request failed (attempt %d/%d): %s — retrying in %ds", attempt + 1, retries, e, wait)
            time.sleep(wait)


def download_ratings():
    """Download food hygiene ratings from the FSA API."""
    all_establishments = []

    for la_id in LOCAL_AUTHORITIES:
        log.info("Fetching local authority %d...", la_id)
        page = 1
        while True:
            resp = _get_with_retry(
                FSA_API,
                params={"localAuthorityId": la_id, "pageSize": 5000, "pageNumber": page},
                headers=FSA_HEADERS,
            )
            data = resp.json()
            establishments = data.get("establishments", [])
            if not establishments:
                break
            all_establishments.extend(establishments)
            total_pages = data.get("meta", {}).get("totalPages", 1)
            log.info("  Page %d/%d — %d establishments", page, total_pages, len(establishments))
            if page >= total_pages:
                break
            page += 1

    log.info("Downloaded %d establishments total", len(all_establishments))
    return all_establishments


def load_raw(establishments):
    """Load establishments into raw.food_ratings (truncate-and-reload)."""
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    cur.execute("TRUNCATE TABLE raw.food_ratings")

    for est in establishments:
        geocode = est.get("geocode") or {}
        cur.execute(
            """
            INSERT INTO raw.food_ratings
                (fhrs_id, business_name, business_type, business_type_id,
                 address_line_1, address_line_2, address_line_3, address_line_4,
                 postcode, rating_value, rating_date, local_authority,
                 longitude, latitude)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            (
                est.get("FHRSID"),
                est.get("BusinessName"),
                est.get("BusinessType"),
                est.get("BusinessTypeID"),
                est.get("AddressLine1"),
                est.get("AddressLine2"),
                est.get("AddressLine3"),
                est.get("AddressLine4"),
                est.get("PostCode"),
                est.get("RatingValue"),
                est.get("RatingDate"),
                est.get("LocalAuthorityName"),
                geocode.get("longitude"),
                geocode.get("latitude"),
            ),
        )

    conn.commit()
    row_count = len(establishments)
    log.info("Loaded %d rows into raw.food_ratings", row_count)
    cur.close()
    conn.close()
    return row_count


def run_quality_gate(df):
    """Quality Gate 1: validate raw data with Great Expectations.

    Checks:
      1. Table is not empty
      2. business_name is never null
      3. rating_value is in the expected set (0-5, Exempt, AwaitingInspection, ...)
      4. rating_date is never null
    """
    log.info("Running Quality Gate 1...")

    context = gx.get_context(mode="ephemeral")
    datasource = context.data_sources.add_pandas("pandas")
    asset = datasource.add_dataframe_asset("raw_food_ratings")
    batch_def = asset.add_batch_definition_whole_dataframe("batch")

    suite = context.suites.add(ExpectationSuite(name="raw_quality_gate"))
    suite.add_expectation(
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=1)
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToNotBeNull(column="business_name")
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="rating_value",
            value_set=[
                "0", "1", "2", "3", "4", "5",
                "Exempt", "AwaitingInspection", "AwaitingPublication",
            ],
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToNotBeNull(column="rating_date")
    )

    validation_def = context.validation_definitions.add(
        gx.ValidationDefinition(name="raw_validation", data=batch_def, suite=suite)
    )
    result = validation_def.run(batch_parameters={"dataframe": df})
    return result


def push_metrics(duration, row_count, gx_result):
    """Push stage metrics to Prometheus push gateway."""
    registry = CollectorRegistry()

    Gauge("pipeline_duration_seconds", "Stage duration", registry=registry).set(duration)
    Gauge("pipeline_rows_total", "Rows processed", registry=registry).set(row_count)

    passed = sum(1 for r in gx_result.results if r.success)
    failed = sum(1 for r in gx_result.results if not r.success)

    Gauge("pipeline_checks_passed", "Quality checks passed", registry=registry).set(passed)
    Gauge("pipeline_checks_failed", "Quality checks failed", registry=registry).set(failed)

    push_to_gateway(PUSHGATEWAY_URL, job="food_pipeline", grouping_key={"stage": "ingest"}, registry=registry)
    log.info("Pushed metrics — duration=%.1fs, rows=%d, passed=%d, failed=%d", duration, row_count, passed, failed)


def main():
    start = time.time()

    establishments = download_ratings()
    row_count = load_raw(establishments)

    engine = create_engine(
        f"postgresql://{DB_CONFIG['user']}:{DB_CONFIG['password']}"
        f"@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}"
    )
    df = pd.read_sql("SELECT * FROM raw.food_ratings", engine)
    engine.dispose()

    gx_result = run_quality_gate(df)
    duration = time.time() - start
    push_metrics(duration, row_count, gx_result)

    log.info("Quality Gate 1 results:")
    for r in gx_result.results:
        status = "PASS" if r.success else "FAIL"
        log.info("  %s  %s", status, r.expectation_config.type)

    if not gx_result.success:
        log.warning("Quality Gate 1 has failures — check results above")


if __name__ == "__main__":
    main()
