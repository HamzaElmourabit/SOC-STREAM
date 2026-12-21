"""Deduplicate Iceberg Bronze by Kafka coordinates, retaining prior snapshots.

The command is a dry run unless ``--apply`` is specified. On apply, an Iceberg
overwrite creates a new snapshot; it does not expire or remove previous ones.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from streaming.stream_processor import BRONZE_TABLE, create_spark_session

ROOT_DIR = Path(__file__).resolve().parents[1]
REPORT_PATH = ROOT_DIR / "data_quality" / "reports" / "bronze_dedup_repair.json"
KEY_COLUMNS = ("topic", "partition", "offset")


def inspect_bronze(spark) -> dict[str, int | str | None]:
    from pyspark.sql import functions as F

    dataframe = spark.table(BRONZE_TABLE)
    columns = dataframe.columns
    payload_hash = F.sha2(F.to_json(F.struct(*[F.col(name) for name in columns])), 256)
    grouped = dataframe.groupBy(*KEY_COLUMNS).agg(
        F.count(F.lit(1)).alias("copies"),
        F.countDistinct(payload_hash).alias("variants"),
    )
    summary = grouped.agg(
        F.count(F.lit(1)).alias("unique_keys"),
        F.sum(F.greatest(F.col("copies") - F.lit(1), F.lit(0))).alias("duplicate_rows"),
        F.sum(F.when(F.col("variants") > 1, 1).otherwise(0)).alias("conflicting_keys"),
    ).first()
    snapshot = spark.sql(
        f"SELECT snapshot_id FROM {BRONZE_TABLE}.snapshots "
        "ORDER BY committed_at DESC LIMIT 1"
    ).first()
    return {
        "row_count": dataframe.count(),
        "unique_key_count": int(summary["unique_keys"] or 0),
        "duplicate_rows": int(summary["duplicate_rows"] or 0),
        "conflicting_keys": int(summary["conflicting_keys"] or 0),
        "snapshot_id_before": str(snapshot["snapshot_id"]) if snapshot else None,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write one row per Kafka coordinate in a new Iceberg snapshot.",
    )
    args = parser.parse_args()

    spark = create_spark_session("SOC-STREAM Bronze duplicate repair")
    try:
        before = inspect_bronze(spark)
        if before["conflicting_keys"]:
            raise RuntimeError(
                "Refusing to deduplicate: records with the same Kafka coordinates "
                "have different payloads."
            )

        result: dict[str, object] = {
            "table": BRONZE_TABLE,
            "mode": "apply" if args.apply else "dry-run",
            "before": before,
            "applied_at_utc": datetime.now(timezone.utc).isoformat(),
        }

        if args.apply and before["duplicate_rows"]:
            from pyspark.sql import functions as F
            from pyspark.storagelevel import StorageLevel

            unique_rows = (
                spark.table(BRONZE_TABLE)
                .dropDuplicates(list(KEY_COLUMNS))
                .persist(StorageLevel.MEMORY_AND_DISK)
            )
            try:
                staged_count = unique_rows.count()
                if staged_count != before["unique_key_count"]:
                    raise RuntimeError(
                        f"Staged row count {staged_count} does not match the "
                        f"{before['unique_key_count']} unique Kafka keys."
                    )
                unique_rows.writeTo(BRONZE_TABLE).overwrite(F.lit(True))
            finally:
                unique_rows.unpersist()

            after = inspect_bronze(spark)
            if after["row_count"] != before["unique_key_count"] or after["duplicate_rows"]:
                raise RuntimeError(
                    "Bronze overwrite did not produce exactly one row per Kafka coordinate; "
                    "the previous Iceberg snapshot remains available for rollback."
                )
            result["after"] = after
        elif args.apply:
            result["after"] = before

        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        REPORT_PATH.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
