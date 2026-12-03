# SOC-STREAM agent instructions

## Project

- SOC-STREAM is a Windows-first Kappa architecture prototype for CIC-IDS2017 network intrusion detection.
- Preserve the Medallion flow: Kafka -> Bronze -> Silver -> Gold, with quarantine for rejected events.
- CIC-IDS2017 is historical/simulated data. Kafka publication is not live network capture.
- Treat `docs/architecture.md` and `README.md` as the architecture reference. The README may describe target components that are not implemented or validated.

## Repository conventions

- Use the existing Python layout: `ingestion/`, `streaming/`, `Preprocessing/`, `scripts/`, `analytics/`, `tests/`, and the platform directories described in `README.md`.
- Follow existing Python style: standard-library imports, clear functions, explicit type hints where practical, and `Path` objects for filesystem work.
- Keep the repository root as the working directory for commands and relative paths.
- Do not rename or move existing data, checkpoint, storage, topic, or environment names unless the task explicitly requires it.
- Prefer focused changes over broad refactors. Read and preserve unrelated working-tree changes.

## Data and schemas

- Keep the 78 CIC-IDS2017 numeric feature names consistent across the producer, Spark event schema, tests, and feature selection.
- Preserve `event_id`, `Label`, `target`, `source_file`, and `ingestion_timestamp` semantics.
- `target` is `0` for `BENIGN` and `1` for every other label.
- `event_id` must be non-empty and stable. Kafka keys must match the payload `event_id` when a key is present.
- Never use the original label as an ML feature. Labels may be retained for auditing and evaluation.
- Replace infinities and non-finite numeric values according to existing preparation behavior, then reject or quarantine structurally invalid events.
- Preserve original Bronze/audit data; do not perform destructive transformations in Bronze.
- Silver must normalize, type, validate, deduplicate, and isolate invalid records.
- Gold must use window and label keys deterministically and keep aggregation logic idempotent.
- Do not commit raw CIC-IDS2017 CSV files, generated sample files, secrets, backups, checkpoints, or local storage outputs. Respect `.gitignore`.

## Spark and streaming

- PySpark is the current implementation for streaming; Spark 4 is required by `requirements.txt`.
- Spark setup on Windows requires JDK 17 and Hadoop/`winutils.exe` for local paths. Reuse `configure_java()` and `configure_hadoop()` behavior instead of bypassing it.
- Kafka is available to host processes at `localhost:9092`; container-to-container communication uses `kafka:19092`.
- The main producer topic is `network-events`; NiFi publishes to `nifi-network-events`.
- Spark checkpoint and output paths must remain separate for Bronze, Silver, Gold, and quarantine.
- Keep event timestamps, watermarks, deduplication, and batch retry behavior deterministic and document any changes to them.
- Before introducing Iceberg, MinIO, MLlib, PostgreSQL, Airflow, or MLflow behavior, verify that it is in scope and update architecture/status documentation with the real validation state.

## Configuration and secrets

- Load local configuration from `.env`; use `.env.example` for names and safe defaults.
- Never add credentials or sensitive NiFi/JWT/TLS values to source control or logs.
- Kafka, NiFi, and producer settings should be environment-configurable with existing names:
  `NIFI_USERNAME`, `NIFI_PASSWORD`, `NIFI_SENSITIVE_PROPS_KEY`, `NIFI_BASE_URL`,
  `NIFI_CA_CERT`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `MAX_EVENTS`,
  and `PRODUCER_DELAY_SECONDS`.
- A local NiFi TLS context may disable verification only for localhost. Require `NIFI_CA_CERT` for remote hosts.

## Validation

- Run the smallest relevant tests after a change:
  `& .\.venv\Scripts\python.exe -m pytest tests/test_prepared_dataset.py`
  `& .\.venv\Scripts\python.exe -m pytest tests/test_stream_processor.py`
- Run both test files together for cross-component changes:
  `& .\.venv\Scripts\python.exe -m pytest tests`
- PySpark tests require Java 17 and a runnable Hadoop/Windows setup; do not describe infrastructure tests as passing unless they actually ran.
- Add or update pytest coverage for behavior changes, especially event validation, schema consistency, quarantine reasons, deduplication, and idempotent Gold writes.
- Keep tests reproducible and local: use `tmp_path` for generated output and fixtures rather than committing runtime data.

## Implementation guidance

- Add tests before or alongside behavior changes, following the existing pytest patterns in `tests/`.
- Verify schema/count assumptions against `NUMERIC_FEATURE_COLUMNS` and `build_event_schema()` rather than duplicating feature lists.
- Use deterministic batch paths and avoid deleting or overwriting unrelated stored data.
- If Docker Compose or NiFi behavior changes, update `docker-compose.yml`, the relevant README, and the validation status. Do not mark a component operational unless an end-to-end check has succeeded.
- Update `README.md` and `docs/architecture.md` when implementation status or architecture claims change.
