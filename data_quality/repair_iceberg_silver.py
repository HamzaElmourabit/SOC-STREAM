"""Preview or safely repair legacy Silver rows in the MinIO Iceberg table."""

from __future__ import annotations

import argparse
from pathlib import Path

from data_quality.backfill_silver_source_file import build_source_file_map
from data_quality.validate_silver import (
    PROJECT_ROOT,
    SILVER_COLUMNS,
    TIMESTAMP_COLUMNS,
    validate_silver_dataframe,
)
from data_quality.gx_utils import normalize_timestamp_columns
from streaming.stream_processor import (
    NUMERIC_FEATURE_COLUMNS,
    SILVER_TABLE,
    create_spark_session,
)


SOURCE_PATH = PROJECT_ROOT / "data" / "samples"
REPORT_PATH = (
    PROJECT_ROOT / "data_quality" / "reports" / "silver_iceberg_repair_report.csv"
)


def prepare_repaired_silver(spark, source_files: dict[str, str]):
    """Fill exact file provenance and deduplicate identical event replays."""
    from pyspark.sql import Window, functions as F

    original = spark.read.format("iceberg").load(SILVER_TABLE)
    source_mapping = spark.createDataFrame(
        [(event_id, file_name) for event_id, file_name in source_files.items()],
        ["map_event_id", "expected_source_file"],
    )
    joined = original.alias("silver").join(
        source_mapping.alias("mapping"),
        F.col("silver.event_id") == F.col("mapping.map_event_id"),
        "left",
    )

    unknown_ids = joined.filter(F.col("mapping.map_event_id").isNull()).limit(1).count()
    if unknown_ids:
        raise ValueError(
            "Silver contient au moins un event_id absent des JSONL préparés ; "
            "aucune réparation n’a été appliquée."
        )

    existing_source = F.col("silver.source_file")
    expected_source = F.col("mapping.expected_source_file")
    conflicts = joined.filter(
        existing_source.isNotNull()
        & (F.trim(existing_source) != "")
        & (existing_source != expected_source)
    ).limit(1).count()
    if conflicts:
        raise ValueError(
            "Silver contient une provenance source_file contradictoire ; "
            "aucune réparation n’a été appliquée."
        )

    original_columns = original.columns
    enriched = joined.select(
        *[
            (
                F.when(
                    existing_source.isNull() | (F.trim(existing_source) == ""),
                    expected_source,
                )
                .otherwise(existing_source)
                .alias("source_file")
                if column == "source_file"
                else F.col(f"silver.`{column}`").alias(column)
            )
            for column in original_columns
        ]
    )

    payload_columns = [*NUMERIC_FEATURE_COLUMNS, "Label", "target", "source_file"]
    content_signature = F.to_json(
        F.struct(*[F.col(f"`{column}`") for column in payload_columns])
    )
    conflicts_by_id = (
        enriched.withColumn("_content_signature", content_signature)
        .groupBy("event_id")
        .agg(F.countDistinct("_content_signature").alias("content_variants"))
        .filter(F.col("content_variants") > 1)
        .limit(1)
        .count()
    )
    if conflicts_by_id:
        raise ValueError(
            "Des event_id dupliqués ont des caractéristiques ou labels différents ; "
            "aucune ligne ne sera supprimée."
        )

    total_rows = original.count()
    missing_source_rows = original.filter(
        F.col("source_file").isNull() | (F.trim(F.col("source_file")) == "")
    ).count()
    duplicate_groups = (
        original.groupBy("event_id")
        .count()
        .filter(F.col("count") > 1)
    )
    duplicate_ids = duplicate_groups.count()
    duplicate_rows = duplicate_groups.agg(
        F.sum(F.col("count") - 1).alias("extra_rows")
    ).first()["extra_rows"] or 0

    first_record = Window.partitionBy("event_id").orderBy(
        F.col("kafka_timestamp").asc_nulls_last(),
        F.col("topic").asc(),
        F.col("partition").asc(),
        F.col("offset").asc(),
    )
    repaired = (
        enriched.withColumn("_event_rank", F.row_number().over(first_record))
        .filter(F.col("_event_rank") == 1)
        .drop("_event_rank")
        .select(*[F.col(f"`{column}`") for column in SILVER_COLUMNS])
    )
    stats = {
        "total_rows": total_rows,
        "missing_source_rows": missing_source_rows,
        "duplicate_ids": duplicate_ids,
        "duplicate_rows_removed": int(duplicate_rows),
    }
    return repaired, stats


def _latest_snapshot_id(spark) -> int | None:
    rows = spark.sql(
        f"SELECT snapshot_id FROM {SILVER_TABLE}.snapshots "
        "ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    return int(rows[0]["snapshot_id"]) if rows else None


def repair_silver(apply: bool = False) -> dict[str, int]:
    """Validate a repaired copy; on apply, overwrite atomically with rollback."""
    from pyspark.sql import functions as F

    source_files = build_source_file_map(SOURCE_PATH)
    spark = create_spark_session("SOC-STREAM Silver Iceberg repair")
    try:
        repaired, stats = prepare_repaired_silver(spark, source_files)
        print(
            "Silver Iceberg: "
            f"{stats['total_rows']} lignes, "
            f"{stats['missing_source_rows']} source_file manquants, "
            f"{stats['duplicate_ids']} event_id répétés, "
            f"{stats['duplicate_rows_removed']} lignes redondantes."
        )

        pandas_data = repaired.toPandas()
        pandas_data = normalize_timestamp_columns(pandas_data, TIMESTAMP_COLUMNS)
        valid = validate_silver_dataframe(pandas_data, report_path=REPORT_PATH)
        if not valid:
            raise ValueError(
                f"La copie préparée échoue aux règles Silver ; consulter {REPORT_PATH}. "
                "La table Iceberg d’origine n’a pas été modifiée."
            )

        if not apply:
            print(
                "Prévisualisation validée ; table inchangée. "
                "Ajouter --apply pour créer un nouveau snapshot Iceberg."
            )
            return stats

        previous_snapshot = _latest_snapshot_id(spark)
        repaired.writeTo(SILVER_TABLE).overwrite(F.lit(True))
        try:
            checked = spark.read.format("iceberg").load(SILVER_TABLE).toPandas()
            checked = normalize_timestamp_columns(checked, TIMESTAMP_COLUMNS)
            post_write_valid = validate_silver_dataframe(
                checked,
                report_path=REPORT_PATH,
            )
            if not post_write_valid:
                raise RuntimeError(
                    f"La validation post-écriture a échoué ; consulter {REPORT_PATH}."
                )
        except Exception as error:
            if previous_snapshot is None:
                raise RuntimeError(
                    "La vérification après écriture a échoué et aucun snapshot "
                    "antérieur n’est disponible pour le rollback."
                ) from error
            spark.sql(
                f"CALL soc_catalog.system.rollback_to_snapshot "
                f"('{SILVER_TABLE.split('.', 1)[1]}', {previous_snapshot})"
            )
            raise RuntimeError(
                "La vérification après écriture a échoué ; retour au snapshot "
                f"{previous_snapshot} effectué."
            ) from error

        print(
            "Réparation appliquée et validée. Snapshot précédent conservé : "
            f"{previous_snapshot}."
        )
        return stats
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Répare la provenance et les replays identiques de la table Silver Iceberg. "
            "Par défaut, seule une prévisualisation validée est effectuée."
        )
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Écrit un nouveau snapshot après validation de la copie corrigée.",
    )
    args = parser.parse_args()
    repair_silver(apply=args.apply)


if __name__ == "__main__":
    main()
