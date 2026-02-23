"""
Stage 2: Transform raw.food_ratings into clean.food_ratings.

Cleans the data (drop nulls, normalise ratings, deduplicate), runs Quality
Gate 2 with Great Expectations, and pushes metrics to Prometheus.
"""

import logging
import os
import time

import great_expectations as gx
import pandas as pd
import psycopg2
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

VALID_RATINGS = {"0", "1", "2", "3", "4", "5"}


def transform():
    """Clean raw data and load into clean.food_ratings."""
    engine = create_engine(
        f"postgresql://{DB_CONFIG['user']}:{DB_CONFIG['password']}"
        f"@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}"
    )
    conn = psycopg2.connect(**DB_CONFIG)
    df = pd.read_sql("SELECT * FROM raw.food_ratings", engine)
    engine.dispose()
    raw_count = len(df)
    log.info("Read %d rows from raw.food_ratings", raw_count)

    # 1. Drop null business names
    before = len(df)
    df = df.dropna(subset=["business_name"])
    dropped_null_name = before - len(df)
    log.info("Dropped %d rows with null business_name", dropped_null_name)

    # 2. Keep only valid numeric ratings (0-5), drop Exempt/AwaitingInspection/etc.
    before = len(df)
    df = df[df["rating_value"].isin(VALID_RATINGS)]
    dropped_invalid_rating = before - len(df)
    log.info("Dropped %d rows with non-numeric rating", dropped_invalid_rating)

    # 3. Normalise rating_value to integer
    df = df.copy()
    df["rating_value"] = df["rating_value"].astype(int)

    # 4. Parse rating_date to proper date
    df["rating_date"] = pd.to_datetime(df["rating_date"], errors="coerce")
    before = len(df)
    df = df.dropna(subset=["rating_date"])
    dropped_bad_date = before - len(df)
    log.info("Dropped %d rows with unparseable dates", dropped_bad_date)
    df["rating_date"] = df["rating_date"].dt.date

    # 5. Deduplicate by business_name + postcode (keep latest inspection)
    before = len(df)
    df = df.sort_values("rating_date", ascending=False)
    df = df.drop_duplicates(subset=["business_name", "postcode"], keep="first")
    dropped_dupes = before - len(df)
    log.info("Dropped %d duplicate rows", dropped_dupes)

    # 6. Cast coordinates
    df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
    df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce")

    clean_count = len(df)
    total_dropped = raw_count - clean_count

    log.info("=" * 50)
    log.info("CLEANING REPORT")
    log.info("=" * 50)
    log.info("Raw rows:            %10d", raw_count)
    log.info("-" * 50)
    log.info("Null business name:  %10d  (%.2f%%)", dropped_null_name, 100 * dropped_null_name / max(raw_count, 1))
    log.info("Invalid rating:      %10d  (%.2f%%)", dropped_invalid_rating, 100 * dropped_invalid_rating / max(raw_count, 1))
    log.info("Bad date:            %10d  (%.2f%%)", dropped_bad_date, 100 * dropped_bad_date / max(raw_count, 1))
    log.info("Duplicates:          %10d  (%.2f%%)", dropped_dupes, 100 * dropped_dupes / max(raw_count, 1))
    log.info("-" * 50)
    log.info("Total dropped:       %10d  (%.2f%%)", total_dropped, 100 * total_dropped / max(raw_count, 1))
    log.info("Clean rows:          %10d  (%.2f%%)", clean_count, 100 * clean_count / max(raw_count, 1))
    log.info("=" * 50)

    # Write to clean schema
    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE clean.food_ratings")

    for _, row in df.iterrows():
        cur.execute(
            """
            INSERT INTO clean.food_ratings
                (fhrs_id, business_name, business_type, postcode,
                 rating_value, rating_date, local_authority,
                 longitude, latitude)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            (
                row.get("fhrs_id"),
                row["business_name"],
                row.get("business_type"),
                row.get("postcode"),
                int(row["rating_value"]),
                row["rating_date"],
                row.get("local_authority"),
                row.get("longitude") if pd.notna(row.get("longitude")) else None,
                row.get("latitude") if pd.notna(row.get("latitude")) else None,
            ),
        )

    conn.commit()
    cur.close()
    conn.close()

    log.info("Loaded %d rows into clean.food_ratings", clean_count)
    return raw_count, clean_count


def run_quality_gate(raw_count):
    """Quality Gate 2: validate cleaned data with Great Expectations.

    Checks:
      1. business_name is never null
      2. rating_value is never null
      3. rating_value is between 0 and 5
      4. Row count is within 20-100% of raw count (cleaning isn't too aggressive)
    """
    log.info("Running Quality Gate 2...")

    engine = create_engine(
        f"postgresql://{DB_CONFIG['user']}:{DB_CONFIG['password']}"
        f"@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}"
    )
    df = pd.read_sql("SELECT * FROM clean.food_ratings", engine)
    engine.dispose()

    context = gx.get_context(mode="ephemeral")
    datasource = context.data_sources.add_pandas("pandas")
    asset = datasource.add_dataframe_asset("clean_food_ratings")
    batch_def = asset.add_batch_definition_whole_dataframe("batch")

    suite = context.suites.add(ExpectationSuite(name="clean_quality_gate"))
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToNotBeNull(column="business_name")
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToNotBeNull(column="rating_value")
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="rating_value", min_value=0, max_value=5
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectTableRowCountToBeBetween(
            min_value=int(raw_count * 0.2), max_value=raw_count
        )
    )

    validation_def = context.validation_definitions.add(
        gx.ValidationDefinition(name="clean_validation", data=batch_def, suite=suite)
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

    push_to_gateway(PUSHGATEWAY_URL, job="food_pipeline", grouping_key={"stage": "transform"}, registry=registry)
    log.info("Pushed metrics — duration=%.1fs, rows=%d, passed=%d, failed=%d", duration, row_count, passed, failed)


def main():
    start = time.time()

    raw_count, clean_count = transform()
    gx_result = run_quality_gate(raw_count)

    duration = time.time() - start
    push_metrics(duration, clean_count, gx_result)

    log.info("Quality Gate 2 results:")
    for r in gx_result.results:
        status = "PASS" if r.success else "FAIL"
        log.info("  %s  %s", status, r.expectation_config.type)

    if not gx_result.success:
        log.warning("Quality Gate 2 has failures — check results above")


if __name__ == "__main__":
    main()
