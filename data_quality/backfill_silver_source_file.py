from __future__ import annotations

import argparse
import json
import os
import shutil
import tempfile
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from data_quality.validate_silver import validate_silver
from streaming.stream_processor import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parent.parent
SOURCE_PATH = PROJECT_ROOT / "data" / "samples"
SILVER_PATH = PROJECT_ROOT / "storage" / "nifi" / "silver"
REPORT_PATH = (
    PROJECT_ROOT
    / "data_quality"
    / "reports"
    / "silver_source_file_backfill_report.csv"
)


def build_source_file_map(source_path: Path) -> dict[str, str]:
    """Map each prepared event ID to its unambiguous JSONL filename."""
    if not source_path.is_dir():
        raise FileNotFoundError(f"Prepared JSONL directory not found: {source_path}")

    source_files = {}
    for file_path in sorted(source_path.glob("*.jsonl")):
        with file_path.open("r", encoding="utf-8") as source:
            for line_number, line in enumerate(source, start=1):
                if not line.strip():
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as error:
                    raise ValueError(
                        f"Invalid prepared JSON at {file_path}:{line_number}"
                    ) from error
                if not isinstance(event, dict):
                    raise ValueError(
                        f"Prepared event must be a JSON object at "
                        f"{file_path}:{line_number}"
                    )

                event_id = event.get("event_id")
                if event_id is None or not str(event_id).strip():
                    raise ValueError(
                        f"Prepared event has no event_id at "
                        f"{file_path}:{line_number}"
                    )
                event_id = str(event_id)
                previous_file = source_files.get(event_id)
                if previous_file is not None:
                    if previous_file != file_path.name:
                        raise ValueError(
                            f"event_id {event_id!r} maps to multiple JSONL files."
                        )
                    raise ValueError(
                        f"Duplicate event_id {event_id!r} in {file_path.name}."
                    )
                source_files[event_id] = file_path.name

    if not source_files:
        raise ValueError(f"No prepared events found in {source_path}.")
    return source_files


def enrich_silver_table(
    table: pa.Table,
    source_files: dict[str, str],
) -> tuple[pa.Table, int]:
    """Fill missing source_file values and reject ambiguous provenance."""
    event_id_index = table.schema.get_field_index("event_id")
    source_file_index = table.schema.get_field_index("source_file")
    if event_id_index < 0 or source_file_index < 0:
        raise ValueError("Silver Parquet must contain event_id and source_file.")
    if not pa.types.is_string(table.schema.field(source_file_index).type):
        raise ValueError("Silver source_file column must have string type.")

    event_ids = table.column(event_id_index).to_pylist()
    existing_values = table.column(source_file_index).to_pylist()
    corrected_values = []
    filled_count = 0

    for event_id, existing_value in zip(event_ids, existing_values):
        expected_value = source_files.get(event_id)
        if expected_value is None:
            raise ValueError(
                f"Silver event_id {event_id!r} has no prepared JSONL match."
            )

        if existing_value is None or not str(existing_value).strip():
            corrected_values.append(expected_value)
            filled_count += 1
        elif existing_value != expected_value:
            raise ValueError(
                f"Silver source_file for event_id {event_id!r} conflicts "
                f"with the prepared JSONL mapping."
            )
        else:
            corrected_values.append(existing_value)

    source_file_field = table.schema.field(source_file_index)
    corrected_table = table.set_column(
        source_file_index,
        source_file_field,
        pa.array(corrected_values, type=source_file_field.type),
    )
    return corrected_table, filled_count


def inspect_silver(
    silver_path: Path,
    source_files: dict[str, str],
) -> tuple[list[Path], int, int]:
    parquet_files = sorted(silver_path.glob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No Silver Parquet files found in {silver_path}.")

    total_rows = 0
    missing_source_files = 0
    for parquet_path in parquet_files:
        table = pq.read_table(parquet_path)
        _, filled_count = enrich_silver_table(table, source_files)
        total_rows += table.num_rows
        missing_source_files += filled_count
    return parquet_files, total_rows, missing_source_files


def _copy_non_data_files(source_path: Path, staging_path: Path) -> None:
    for entry in source_path.iterdir():
        if entry.is_dir():
            shutil.copytree(entry, staging_path / entry.name)
        elif entry.name.endswith((".parquet", ".parquet.crc")):
            continue
        else:
            shutil.copy2(entry, staging_path / entry.name)


def _quoted_column(alias: str, column: str):
    from pyspark.sql import functions as F

    escaped_column = column.replace("`", "``")
    return F.col(f"{alias}.`{escaped_column}`")


def _rewrite_parquet_files(
    parquet_files: list[Path],
    staging_path: Path,
    source_path: Path,
) -> None:
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    spark = None
    try:
        spark = create_spark_session("SOC-STREAM Silver source_file backfill")
        lookup_schema = StructType(
            [StructField("event_id", StringType(), nullable=True)]
        )
        lookup = None
        for source_file in sorted(source_path.glob("*.jsonl")):
            file_lookup = (
                spark.read.schema(lookup_schema)
                .json(source_file.resolve().as_uri())
                .select(
                    "event_id",
                    F.lit(source_file.name).alias("mapped_source_file"),
                )
            )
            lookup = (
                file_lookup
                if lookup is None
                else lookup.unionByName(file_lookup)
            )
        if lookup is None:
            raise FileNotFoundError(f"No prepared JSONL files in {source_path}.")

        for index, parquet_path in enumerate(parquet_files):
            input_frame = spark.read.parquet(parquet_path.resolve().as_uri())
            joined = input_frame.alias("silver").join(
                F.broadcast(lookup).alias("source"),
                _quoted_column("silver", "event_id")
                == _quoted_column("source", "event_id"),
                "left",
            )
            mapped_source_file = _quoted_column(
                "source",
                "mapped_source_file",
            )
            if joined.filter(mapped_source_file.isNull()).limit(1).count():
                raise ValueError(
                    f"Unmapped event_id encountered in {parquet_path.name}."
                )

            existing_source_file = _quoted_column("silver", "source_file")
            source_file_expression = F.when(
                existing_source_file.isNull()
                | (F.trim(existing_source_file) == ""),
                mapped_source_file,
            ).otherwise(existing_source_file)
            output_columns = [
                (
                    source_file_expression.alias(column)
                    if column == "source_file"
                    else _quoted_column("silver", column).alias(column)
                )
                for column in input_frame.columns
            ]
            corrected = joined.select(*output_columns).coalesce(1)

            output_directory = staging_path / f"_rewrite_{index}"
            corrected.write.option("compression", "snappy").mode(
                "errorifexists"
            ).parquet(output_directory.resolve().as_uri())

            output_files = list(output_directory.glob("part-*.parquet"))
            if len(output_files) != 1:
                raise RuntimeError(
                    f"Expected one rewritten Parquet file for "
                    f"{parquet_path.name}, found {len(output_files)}."
                )

            output_file = output_files[0]
            output_checksum = output_directory / f".{output_file.name}.crc"
            if not output_checksum.is_file():
                raise RuntimeError(
                    f"Spark did not create a checksum for {output_file.name}."
                )

            os.replace(output_file, staging_path / parquet_path.name)
            os.replace(
                output_checksum,
                staging_path / f".{parquet_path.name}.crc",
            )
            shutil.rmtree(output_directory)
    finally:
        if spark is not None:
            spark.stop()


def _verify_staging(
    source_files: list[Path],
    staging_path: Path,
    source_file_map: dict[str, str],
) -> None:
    staged_files = sorted(staging_path.glob("*.parquet"))
    if [path.name for path in staged_files] != [
        path.name for path in source_files
    ]:
        raise RuntimeError("The backfill changed the Silver Parquet filenames.")

    for source_path, staged_file in zip(source_files, staged_files):
        original = pq.read_table(source_path)
        corrected = pq.read_table(staged_file)
        if original.num_rows != corrected.num_rows:
            raise RuntimeError(f"Row count changed in {source_path.name}.")

        unchanged_columns = [
            column for column in original.column_names if column != "source_file"
        ]
        if not original.select(unchanged_columns).equals(
            corrected.select(unchanged_columns)
        ):
            raise RuntimeError(
                f"Non-source_file values changed in {source_path.name}."
            )

        expected_values = [
            source_file_map[event_id]
            for event_id in corrected.column("event_id").to_pylist()
        ]
        if corrected.column("source_file").to_pylist() != expected_values:
            raise RuntimeError(
                f"source_file mapping verification failed for "
                f"{source_path.name}."
            )


def backfill_silver(
    silver_path: Path = SILVER_PATH,
    source_path: Path = SOURCE_PATH,
    report_path: Path = REPORT_PATH,
) -> Path:
    source_files = build_source_file_map(source_path)
    parquet_files, total_rows, missing_count = inspect_silver(
        silver_path,
        source_files,
    )
    if missing_count == 0:
        print(f"Silver already has source_file for all {total_rows} rows.")
        return silver_path

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_path = silver_path.with_name(
        f"{silver_path.name}_before_source_file_backfill_{timestamp}"
    )
    if backup_path.exists():
        raise FileExistsError(f"Backup path already exists: {backup_path}")

    staging_path = Path(
        tempfile.mkdtemp(
            prefix=f".{silver_path.name}_source_file_backfill_",
            dir=silver_path.parent,
        )
    )
    promoted = False
    try:
        _copy_non_data_files(silver_path, staging_path)
        _rewrite_parquet_files(parquet_files, staging_path, source_path)
        _verify_staging(parquet_files, staging_path, source_files)

        if not validate_silver(
            silver_path=staging_path,
            report_path=report_path,
        ):
            raise RuntimeError(
                f"Backfill validation failed; see {report_path}."
            )

        os.replace(silver_path, backup_path)
        try:
            os.replace(staging_path, silver_path)
            promoted = True
        except OSError:
            os.replace(backup_path, silver_path)
            raise

        if not validate_silver(silver_path, report_path=report_path):
            failed_path = silver_path.with_name(
                f"{silver_path.name}_failed_source_file_backfill_{timestamp}"
            )
            os.replace(silver_path, failed_path)
            os.replace(backup_path, silver_path)
            promoted = False
            raise RuntimeError(
                f"Post-promotion validation failed. Original Silver restored; "
                f"failed output preserved at {failed_path}."
            )

        print(f"Backfilled {missing_count} of {total_rows} Silver rows.")
        print(f"Original Silver backup: {backup_path}")
        return backup_path
    finally:
        if not promoted and staging_path.exists():
            shutil.rmtree(staging_path)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Backfill missing Silver source_file values from the prepared "
            "JSONL event IDs."
        )
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Create a full backup and promote the validated backfill.",
    )
    args = parser.parse_args()

    source_files = build_source_file_map(SOURCE_PATH)
    parquet_files, total_rows, missing_count = inspect_silver(
        SILVER_PATH,
        source_files,
    )
    print(
        f"Silver rows: {total_rows}; missing source_file values: "
        f"{missing_count}; source files: {len(source_files)}."
    )
    if not args.apply:
        print("Dry run only. Re-run with --apply to write the backfill.")
        return
    if missing_count == 0:
        print("No changes required.")
        return

    backfill_silver()


if __name__ == "__main__":
    main()
