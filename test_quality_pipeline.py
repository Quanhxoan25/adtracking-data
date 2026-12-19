"""Smoke test for the user's PySpark Data Quality pipeline.

Expected project layout (adjust imports below if the files live elsewhere):

project/
  quality/
    __init__.py
    rules.py
    domain.py
    path.py
    fullPath.py
    id.py
    ip.py
    extra.py
  error/
    __init__.py
    error_handler.py
  test_quality_pipeline.py

Run from the project root:
    python test_quality_pipeline.py

The test assumes fullPath_status has already been generated upstream. It tests
validation and relationship checks that consume that field; it does not test
the separate logic that creates fullPath_status.
"""

import base64
import sys
from typing import Dict, List

from pyspark.sql import SparkSession
from pyspark.sql.types import StructField, StructType, StringType

from error.error_handler import init_error_reason
from transformation.domain import checking_valid_domain
from transformation.path import checking_valid_path
from transformation.fullPath import checking_valid_full_path
from transformation.id import (
    checking_valid_guid,
    checking_valid_domain_guid,
    checking_valid_pageloadId,
)
from transformation.ip import checking_valid_ip
from transformation.extra import decoding, extra_classify


def b64(value: str) -> str:
    return base64.b64encode(value.encode("utf-8")).decode("ascii")


COLUMNS = [
    "case_id",
    "domain",
    "path",
    "fullPath",
    "fullPath_status",
    "guid",
    "domain_guid",
    "pageloadId",
    "ip",
    "extra",
    "extra_status",
]

SCHEMA = StructType([StructField(name, StringType(), True) for name in COLUMNS])

VALID_IDS = {
    "guid": "guid-123_ABC",
    "domain_guid": "domain123",
    "pageloadId": "page123",
}


def make_row(case_id: str, **overrides) -> Dict[str, str]:
    row = {
        "case_id": case_id,
        "domain": "example.com",
        "path": "/news",
        "fullPath": "https://example.com/news",
        "fullPath_status": "DOMAIN_WITH_PATH",
        "guid": VALID_IDS["guid"],
        "domain_guid": VALID_IDS["domain_guid"],
        "pageloadId": VALID_IDS["pageloadId"],
        "ip": "8.8.8.8",
        "extra": b64('{"key":"value"}'),
        "extra_status": "ENCODE",
    }
    row.update(overrides)
    return row


def run_pipeline(df):
    # error_reason must be initialized once, before any validation function.
    df = init_error_reason(df)

    # Independent field-level validation.
    df = checking_valid_domain(df)
    df = checking_valid_path(df)
    df = checking_valid_guid(df)
    df = checking_valid_domain_guid(df)
    df = checking_valid_pageloadId(df)
    df = checking_valid_ip(df)

    # Decode/classify extra. These functions add columns, not error codes.
    df = decoding(df)
    df = extra_classify(df)

    # Relationship validation must run after domain/path validation because it
    # reads their error codes from error_reason.
    df = checking_valid_full_path(df)
    return df


def main() -> int:
    spark = (
        SparkSession
        .builder
        .appName("quality-pipeline-smoke-test")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    rows = [
        make_row("valid_all"),
        make_row(
            "domain_trailing_slash",
            domain="example.com/",
            path="/",
            fullPath="https://example.com",
            fullPath_status="DOMAIN_ONLY",
        ),
        make_row(
            "domain_path_mismatch",
            domain="example.com",
            path="/expected",
            fullPath="https://other.com/actual",
            fullPath_status="DOMAIN_WITH_PATH",
        ),
        make_row(
            "all_missing",
            domain=None,
            path=None,
            fullPath=None,
            fullPath_status="MISSING",
            guid=None,
            domain_guid=None,
            pageloadId=None,
            ip=None,
            extra=None,
            extra_status=None,
        ),
        make_row(
            "blank_strings",
            domain="   ",
            path="   ",
            fullPath=None,
            fullPath_status="MISSING",
            guid="   ",
            domain_guid="   ",
            pageloadId="   ",
            ip="   ",
            extra=b64("   "),
            extra_status="ENCODE",
        ),
        make_row(
            "ipv6_valid",
            ip="2001:db8::1",
        ),
        make_row(
            "sentinels",
            domain="-1",
            path="/",
            fullPath=None,
            fullPath_status="MISSING",
            guid="-1",
            domain_guid="-1",
            pageloadId="-1",
            ip="-1",
            extra=None,
            extra_status="RAW",
        ),
        make_row(
            "invalid_fields",
            domain="bad domain",
            path="/bad path",
            fullPath="https://example.com/bad path",
            fullPath_status="INVALID",
            guid="abc/123",
            domain_guid="abc-123",
            pageloadId="page-123",
            ip="999.1.1.1",
            extra=b64("42"),
        ),
        make_row(
            "local_file_path",
            domain=None,
            path=r"C:\logs\file.txt",
            fullPath=None,
            fullPath_status="MISSING",
        ),
        make_row(
            "extra_valid_array",
            extra=b64('[1, 2, {"x": true}]'),
        ),
        make_row(
            "extra_invalid_array",
            extra=b64("[bad]"),
        ),
        make_row(
            "extra_status_null",
            extra=b64('{"should_not_decode": true}'),
            extra_status=None,
        ),
    ]

    expected_errors = {
        "valid_all": set(),
        "domain_trailing_slash": set(),
        "domain_path_mismatch": {
            "full_path_domain_mismatch",
            "full_path_path_mismatch",
        },
        "all_missing": {
            "domain_missing",
            "path_missing",
            "guid_missing",
            "domain_guid_missing",
            "pageloadId_missing",
            "ip_missing",
            "full_path_missing",
        },
        "blank_strings": {
            "domain_missing",
            "path_missing",
            "guid_missing",
            "domain_guid_missing",
            "pageloadId_missing",
            "ip_missing",
            "full_path_missing",
        },
        "ipv6_valid": set(),
        "sentinels": {
            "domain_sentinels",
            "guid_sentinel",
            "domain_guid_sentinel",
            "pageloadId_sentinel",
            "ip_sentinel",
            "full_path_missing",
        },
        "invalid_fields": {
            "domain_invalid_format",
            "path_invalid_format",
            "guid_invalid_format",
            "domain_guid_invalid_format",
            "pageloadId_invalid_format",
            "ip_invalid_format",
            "full_path_invalid_format",
        },
        "local_file_path": {
            "domain_missing",
            "local_file_path",
            "full_path_missing",
        },
        "extra_valid_array": set(),
        "extra_invalid_array": set(),
        "extra_status_null": set(),
    }

    expected_categories = {
        "valid_all": "OBJECT",
        "extra_valid_array": "ARRAY",
        "extra_invalid_array": "INVALID_JSON",
        "extra_status_null": None,
        "blank_strings": "DECODED_EMPTY",
    }

    try:
        source_df = spark.createDataFrame(rows, schema=SCHEMA)
        result_df = run_pipeline(source_df)

        selected = result_df.select(
            "case_id", "error_reason", "extra_decode", "extra_category"
        ).collect()

        failures: List[str] = []
        print("\n=== QUALITY PIPELINE TEST RESULTS ===")

        for row in selected:
            case_id = row["case_id"]
            actual_errors = set(row["error_reason"] or [])
            wanted_errors = expected_errors[case_id]
            actual_category = row["extra_category"]

            error_ok = actual_errors == wanted_errors
            no_duplicate_errors = len(row["error_reason"] or []) == len(actual_errors)
            category_ok = (
                case_id not in expected_categories
                or actual_category == expected_categories[case_id]
            )

            status = "PASS" if error_ok and category_ok and no_duplicate_errors else "FAIL"
            print(f"[{status}] {case_id}")

            if not error_ok:
                failures.append(
                    f"{case_id}: error_reason expected={sorted(wanted_errors)}, "
                    f"actual={sorted(actual_errors)}"
                )
            if not category_ok:
                failures.append(
                    f"{case_id}: extra_category expected="
                    f"{expected_categories[case_id]!r}, actual={actual_category!r}"
                )
            if not no_duplicate_errors:
                failures.append(
                    f"{case_id}: duplicate error codes found in {row['error_reason']!r}"
                )

        if failures:
            print("\n=== DIFFERENCES TO FIX ===")
            for failure in failures:
                print("- " + failure)
            print(f"\nRESULT: FAILED ({len(failures)} assertion(s))")
            return 1

        print(f"\nRESULT: PASSED ({len(rows)} test rows)")
        return 0

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
