"""Orchestrate the implemented SOC-STREAM ingestion and Medallion pipeline."""

from __future__ import annotations

import json
import os
import ssl
import time
from datetime import timedelta
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from kafka import KafkaConsumer, TopicPartition

DATA_DIR = Path("/opt/soc-stream/data/samples")
PROJECT_DIR = "/opt/soc-stream"
NIFI_API_URL = os.getenv("NIFI_BASE_URL", "https://nifi:8443").rstrip("/") + "/nifi-api"
NIFI_TOPIC = "nifi-network-events"
CHECKPOINT = "/opt/airflow/checkpoints/airflow_nifi_network_events_iceberg"
NIFI_PROCESSORS = (
    "SOC-STREAM Log NiFi Ingestion Errors",
    "SOC-STREAM Publish nifi-network-events",
    "SOC-STREAM Add Ingestion Timestamp",
    "SOC-STREAM Fetch CIC-IDS2017 JSONL",
    "SOC-STREAM List CIC-IDS2017 JSONL",
)


def _nifi_request(method: str, path: str, token: str | None = None, form: dict | None = None, payload: dict | None = None):
    # NiFi's token endpoint returns a plain-text JWT; advertising JSON makes
    # NiFi reject the request with HTTP 406.
    headers = {"Accept": "text/plain" if path == "/access/token" else "application/json"}
    body = None
    if form is not None:
        body = urlencode(form).encode("utf-8")
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    elif payload is not None:
        body = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = Request(f"{NIFI_API_URL}{path}", data=body, headers=headers, method=method)
    # NiFi Compose uses a local self-signed certificate. This bypass is limited
    # to the private Docker service URL; set NIFI_TLS_VERIFY=true with a trusted
    # CA certificate outside this local demonstration setup.
    if os.getenv("NIFI_TLS_VERIFY", "false").lower() == "true":
        context = ssl.create_default_context(cafile=os.getenv("NIFI_CA_CERT"))
    else:
        if os.getenv("NIFI_BASE_URL", "https://nifi:8443").split("/")[2].split(":")[0] != "nifi":
            raise RuntimeError("Unverified NiFi TLS is allowed only for the local Compose host 'nifi'.")
        context = ssl._create_unverified_context()
    with urlopen(request, context=context, timeout=15) as response:
        content = response.read().decode("utf-8")
    if not content:
        return None
    return content if path == "/access/token" else json.loads(content)


def ensure_nifi_ingestion() -> dict[str, object]:
    """Ensure the NiFi flow is running and its Kafka topic contains events."""
    username = os.getenv("NIFI_USERNAME")
    password = os.getenv("NIFI_PASSWORD")
    if not username or not password:
        raise RuntimeError("NIFI_USERNAME and NIFI_PASSWORD must be set for Airflow.")

    token = _nifi_request("POST", "/access/token", form={"username": username, "password": password})
    if not token:
        raise RuntimeError("NiFi returned an empty API token.")
    flow = _nifi_request("GET", "/flow/process-groups/root", token=token)
    processors = flow.get("processGroupFlow", {}).get("flow", {}).get("processors", [])
    by_name = {entity.get("component", {}).get("name"): entity for entity in processors}
    missing = [name for name in NIFI_PROCESSORS if name not in by_name]
    if missing:
        raise RuntimeError("NiFi SOC-STREAM processors are missing: " + ", ".join(missing))

    for name in NIFI_PROCESSORS:
        entity = by_name[name]
        component = entity["component"]
        if component.get("state") == "RUNNING":
            continue
        errors = component.get("validationErrors", [])
        if errors:
            raise RuntimeError(f"NiFi processor '{name}' is invalid: " + "; ".join(errors))
        processor_id = component["id"]
        _nifi_request(
            "PUT",
            f"/processors/{processor_id}/run-status",
            token=token,
            payload={"revision": entity["revision"], "state": "RUNNING"},
        )

    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        refreshed = _nifi_request("GET", "/flow/process-groups/root", token=token)
        current = {
            e.get("component", {}).get("name"): e.get("component", {}).get("state")
            for e in refreshed.get("processGroupFlow", {}).get("flow", {}).get("processors", [])
        }
        if all(current.get(name) == "RUNNING" for name in NIFI_PROCESSORS):
            break
        time.sleep(3)
    else:
        states = {name: current.get(name, "missing") for name in NIFI_PROCESSORS}
        raise TimeoutError(f"NiFi flow did not start within 90 seconds: {states}")

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers, enable_auto_commit=False)
        try:
            partitions = consumer.partitions_for_topic(NIFI_TOPIC) or set()
            if partitions:
                topic_partitions = [TopicPartition(NIFI_TOPIC, partition) for partition in partitions]
                consumer.assign(topic_partitions)
                beginning = consumer.beginning_offsets(topic_partitions)
                ending = consumer.end_offsets(topic_partitions)
                available = sum(ending[p] - beginning[p] for p in topic_partitions)
                if available > 0:
                    return {"topic": NIFI_TOPIC, "available_messages": available, "processors_running": len(NIFI_PROCESSORS)}
        finally:
            consumer.close()
        time.sleep(5)
    raise TimeoutError(f"NiFi is running, but Kafka topic {NIFI_TOPIC} has no retained messages.")


def check_jsonl_inputs() -> dict[str, int]:
    """Fail early if a prepared JSONL file cannot supply a valid event."""
    files = sorted(DATA_DIR.glob("*.jsonl"))
    if not files:
        raise FileNotFoundError(f"Aucun fichier JSONL trouvé dans {DATA_DIR}")

    events_checked = 0
    for path in files:
        with path.open(encoding="utf-8") as source:
            first_line = next((line for line in source if line.strip()), None)
        if first_line is None:
            raise ValueError(f"Fichier JSONL vide : {path.name}")
        record = json.loads(first_line)
        if not isinstance(record, dict):
            raise ValueError(f"Le premier enregistrement de {path.name} n'est pas un objet JSON")
        if not record.get("event_id") or not record.get("Label"):
            raise ValueError(f"event_id ou Label manquant dans {path.name}")
        events_checked += 1

    return {"files_checked": len(files), "events_checked": events_checked}


with DAG(
    dag_id="soc_stream_pipeline",
    description=(
        "Prépare et publie les événements, traite Kafka vers Iceberg, "
        "puis valide les couches Bronze, Silver, Gold et Quarantine."
    ),
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "soc-stream", "retries": 0},
    tags=["soc-stream", "kafka", "iceberg", "data-quality"],
) as dag:
    validate_inputs = PythonOperator(
        task_id="validate_jsonl_inputs",
        python_callable=check_jsonl_inputs,
    )

    nifi_ingestion = PythonOperator(
        task_id="ensure_nifi_ingestion",
        python_callable=ensure_nifi_ingestion,
        execution_timeout=timedelta(minutes=5),
    )

    process_medallion = BashOperator(
        task_id="process_kafka_to_iceberg",
        bash_command=(
            "python -m streaming.stream_processor --once "
            "--bootstrap-servers kafka:19092 "
            f"--topic {NIFI_TOPIC} "
            f"--checkpoint {CHECKPOINT}"
        ),
        cwd=PROJECT_DIR,
        execution_timeout=timedelta(minutes=45),
    )

    validate_bronze = BashOperator(
        task_id="validate_bronze",
        bash_command=(
            "python -m data_quality.validate_bronze --source iceberg "
            "--report data_quality/reports/bronze_validation_report.csv"
        ),
        cwd=PROJECT_DIR,
        execution_timeout=timedelta(minutes=30),
    )

    validate_silver = BashOperator(
        task_id="validate_silver",
        bash_command=(
            "python -m data_quality.validate_silver --source iceberg "
            "--report data_quality/reports/silver_validation_report.csv"
        ),
        cwd=PROJECT_DIR,
        execution_timeout=timedelta(minutes=30),
    )

    validate_gold = BashOperator(
        task_id="validate_gold",
        bash_command=(
            "python -m data_quality.validate_gold --source iceberg "
            "--report data_quality/reports/gold_validation_report.csv"
        ),
        cwd=PROJECT_DIR,
        execution_timeout=timedelta(minutes=30),
    )

    validate_quarantine = BashOperator(
        task_id="validate_quarantine",
        bash_command=(
            "python -m data_quality.validate_quarantine --source iceberg "
            "--report data_quality/reports/quarantine_validation_report.csv"
        ),
        cwd=PROJECT_DIR,
        execution_timeout=timedelta(minutes=30),
    )

    publish_dashboard_snapshot = BashOperator(
        task_id="publish_dashboard_snapshot",
        bash_command="python -m dashboard.export_gold",
        cwd=PROJECT_DIR,
    )

    (
        validate_inputs
        >> nifi_ingestion
        >> process_medallion
        >> validate_bronze
        >> validate_silver
        >> validate_gold
        >> validate_quarantine
        >> publish_dashboard_snapshot
    )
