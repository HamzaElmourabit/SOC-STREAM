from __future__ import annotations

import json
import os
import ssl
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, urlopen

from dotenv import load_dotenv


ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

NIFI_BASE_URL = os.getenv("NIFI_BASE_URL", "https://localhost:8443").rstrip("/")
NIFI_API_URL = f"{NIFI_BASE_URL}/nifi-api"
NIFI_TOPIC = "nifi-network-events"
NIFI_INPUT_DIRECTORY = "/opt/soc-stream/input"
ROOT_PROCESS_GROUP_ID = "root"

KAFKA_CONNECTION_SERVICE = "org.apache.nifi.kafka.service.Kafka3ConnectionService"
PROCESSOR_TYPES = {
    "list": "org.apache.nifi.processors.standard.ListFile",
    "fetch": "org.apache.nifi.processors.standard.FetchFile",
    "transform": "org.apache.nifi.processors.standard.ReplaceText",
    "publish": "org.apache.nifi.kafka.processors.PublishKafka",
    "error": "org.apache.nifi.processors.standard.LogMessage",
}


def create_ssl_context() -> ssl.SSLContext:
    ca_certificate = os.getenv("NIFI_CA_CERT")
    if ca_certificate:
        return ssl.create_default_context(cafile=ca_certificate)

    hostname = urlsplit(NIFI_BASE_URL).hostname
    if hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise RuntimeError(
            "NIFI_CA_CERT is required when connecting to a non-local NiFi host."
        )

    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    return context


SSL_CONTEXT = create_ssl_context()


def api_request(
    method: str,
    path: str,
    token: str | None = None,
    payload: dict[str, Any] | None = None,
    form: dict[str, str] | None = None,
) -> Any:
    headers = {
        "Accept": "text/plain" if path == "/access/token" else "application/json"
    }
    body = None

    if payload is not None:
        body = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    elif form is not None:
        body = urlencode(form).encode("utf-8")
        headers["Content-Type"] = "application/x-www-form-urlencoded"

    if token:
        headers["Authorization"] = f"Bearer {token}"

    request = Request(
        f"{NIFI_API_URL}{path}",
        data=body,
        headers=headers,
        method=method,
    )
    try:
        with urlopen(request, context=SSL_CONTEXT, timeout=20) as response:
            response_body = response.read()
    except HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"NiFi API {method} {path} failed ({error.code}): {detail}"
        ) from error
    except URLError as error:
        raise RuntimeError(
            f"Cannot reach NiFi API at {NIFI_BASE_URL}: {error.reason}"
        ) from error

    if not response_body:
        return None

    decoded = response_body.decode("utf-8")
    if path == "/access/token":
        return decoded.strip()
    return json.loads(decoded)


def authenticate() -> str:
    username = os.getenv("NIFI_USERNAME")
    password = os.getenv("NIFI_PASSWORD")
    if not username or not password:
        raise RuntimeError(
            "Set NIFI_USERNAME and NIFI_PASSWORD in the environment or .env file."
        )

    token = api_request(
        "POST",
        "/access/token",
        form={"username": username, "password": password},
    )
    if not token:
        raise RuntimeError("NiFi returned an empty access token.")
    return token


def get_json(token: str, path: str) -> dict[str, Any]:
    result = api_request("GET", path, token=token)
    if not isinstance(result, dict):
        raise RuntimeError(f"Expected a JSON object from NiFi API {path}.")
    return result


def get_root_flow(token: str) -> dict[str, Any]:
    response = get_json(
        token, f"/flow/process-groups/{ROOT_PROCESS_GROUP_ID}"
    )
    try:
        return response["processGroupFlow"]["flow"]
    except KeyError as error:
        raise RuntimeError("NiFi returned an unexpected root process-group flow.") from error


def get_bundle(
    token: str,
    type_collection: str,
    type_name: str,
    response_key: str,
) -> dict[str, str]:
    encoded_type = quote(type_name, safe="")
    response = get_json(
        token, f"/flow/{type_collection}?type={encoded_type}"
    )
    component_types = response.get(response_key, [])
    for component_type in component_types:
        if component_type.get("type") == type_name:
            bundle = component_type.get("bundle")
            if bundle:
                return bundle
    raise RuntimeError(
        f"NiFi does not have the required component type installed: {type_name}"
    )


def find_component(
    token: str,
    collection: str,
    name: str,
) -> dict[str, Any] | None:
    if collection == "controllerServices":
        response = get_json(
            token,
            f"/flow/process-groups/{ROOT_PROCESS_GROUP_ID}/controller-services",
        )
        entities = response.get("controllerServices", [])
    else:
        entities = get_root_flow(token).get(collection, [])

    for entity in entities:
        component = entity.get("component", {})
        if component.get("name") == name:
            return entity
    return None


def create_controller_service(
    token: str,
    name: str,
    service_type: str,
    properties: dict[str, str],
) -> dict[str, Any]:
    existing = find_component(token, "controllerServices", name)
    if existing:
        component = existing["component"]
        if component.get("type") != service_type:
            raise RuntimeError(f"Existing NiFi service '{name}' has an unexpected type.")
        current_properties = component.get("properties") or {}
        if any(current_properties.get(key) != value for key, value in properties.items()):
            raise RuntimeError(
                f"Existing NiFi service '{name}' has different properties; "
                "review it in the NiFi UI before rerunning provisioning."
            )
        return existing

    bundle = get_bundle(
        token,
        "controller-service-types",
        service_type,
        "controllerServiceTypes",
    )
    entity = api_request(
        "POST",
        f"/process-groups/{ROOT_PROCESS_GROUP_ID}/controller-services",
        token=token,
        payload={
            "revision": {"version": 0},
            "component": {
                "type": service_type,
                "bundle": bundle,
                "name": name,
                "properties": properties,
            },
        },
    )
    if not isinstance(entity, dict):
        raise RuntimeError(f"NiFi did not create controller service '{name}'.")
    return entity


def create_processor(
    token: str,
    name: str,
    processor_type: str,
    properties: dict[str, str],
    auto_terminated_relationships: list[str],
    position: tuple[int, int],
    scheduling_period: str = "0 sec",
) -> dict[str, Any]:
    existing = find_component(token, "processors", name)
    if existing:
        component = existing["component"]
        if component.get("type") != processor_type:
            raise RuntimeError(
                f"Existing NiFi processor '{name}' differs from the expected flow; "
                "review it in the NiFi UI before rerunning provisioning."
            )
        return update_processor_properties(token, existing, properties)

    bundle = get_bundle(
        token,
        "processor-types",
        processor_type,
        "processorTypes",
    )
    entity = api_request(
        "POST",
        f"/process-groups/{ROOT_PROCESS_GROUP_ID}/processors",
        token=token,
        payload={
            "revision": {"version": 0},
            "component": {
                "type": processor_type,
                "bundle": bundle,
                "name": name,
                "position": {"x": position[0], "y": position[1]},
                "config": {
                    "properties": properties,
                    "schedulingStrategy": "TIMER_DRIVEN",
                    "schedulingPeriod": scheduling_period,
                    "autoTerminatedRelationships": auto_terminated_relationships,
                },
            },
        },
    )
    if not isinstance(entity, dict):
        raise RuntimeError(f"NiFi did not create processor '{name}'.")
    return entity


def update_processor_properties(
    token: str,
    processor: dict[str, Any],
    properties: dict[str, str],
) -> dict[str, Any]:
    component = processor["component"]
    processor_id = component["id"]
    current_config = component.get("config") or {}
    current_properties = current_config.get("properties") or {}
    merged_properties = dict(current_properties)
    merged_properties.update(properties)

    if all(current_properties.get(key) == value for key, value in properties.items()):
        return processor

    path = f"/processors/{processor_id}"
    if component.get("state") == "RUNNING":
        api_request(
            "PUT",
            f"{path}/run-status",
            token=token,
            payload={"revision": processor["revision"], "state": "STOPPED"},
        )
        wait_for_state(token, path, "STOPPED")
        processor = get_json(token, path)
        current_config = processor["component"].get("config") or {}
        merged_properties = dict(current_config.get("properties") or {})
        merged_properties.update(properties)

    config = {
        key: current_config[key]
        for key in (
            "schedulingStrategy",
            "schedulingPeriod",
            "executionNode",
            "concurrentlySchedulableTaskCount",
            "penaltyDuration",
            "yieldDuration",
            "bulletinLevel",
            "runDurationMillis",
            "autoTerminatedRelationships",
        )
        if key in current_config
    }
    config["properties"] = merged_properties
    entity = api_request(
        "PUT",
        path,
        token=token,
        payload={
            "revision": processor["revision"],
            "component": {"id": processor_id, "config": config},
        },
    )
    if not isinstance(entity, dict):
        raise RuntimeError(f"NiFi did not update processor '{component.get('name')}'.")
    return entity


def ensure_connection(
    token: str,
    source_id: str,
    destination_id: str,
    relationships: list[str],
) -> None:
    for entity in get_root_flow(token).get("connections", []):
        component = entity.get("component", {})
        source = component.get("source", {})
        destination = component.get("destination", {})
        if (
            source.get("id") == source_id
            and destination.get("id") == destination_id
            and set(component.get("selectedRelationships", []))
            == set(relationships)
        ):
            return

    api_request(
        "POST",
        f"/process-groups/{ROOT_PROCESS_GROUP_ID}/connections",
        token=token,
        payload={
            "revision": {"version": 0},
            "component": {
                "source": {
                    "id": source_id,
                    "type": "PROCESSOR",
                    "groupId": ROOT_PROCESS_GROUP_ID,
                },
                "destination": {
                    "id": destination_id,
                    "type": "PROCESSOR",
                    "groupId": ROOT_PROCESS_GROUP_ID,
                },
                "selectedRelationships": relationships,
                "flowFileExpiration": "0 sec",
                "backPressureDataSizeThreshold": "1 GB",
                "backPressureObjectThreshold": 10000,
                "prioritizers": [],
            },
        },
    )


def enable_controller_service(token: str, service_id: str) -> None:
    service = get_json(token, f"/controller-services/{service_id}")
    if service["component"].get("state") == "ENABLED":
        return

    api_request(
        "PUT",
        f"/controller-services/{service_id}/run-status",
        token=token,
        payload={"revision": service["revision"], "state": "ENABLED"},
    )
    wait_for_state(token, f"/controller-services/{service_id}", "ENABLED")


def wait_for_state(token: str, path: str, desired_state: str) -> dict[str, Any]:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        entity = get_json(token, path)
        state = entity.get("component", {}).get("state")
        if state == desired_state:
            return entity
        if state in {"INVALID", "DISABLED"} and desired_state == "RUNNING":
            errors = entity.get("component", {}).get("validationErrors", [])
            raise RuntimeError(
                f"NiFi component did not become {desired_state}: "
                + "; ".join(errors or [f"current state is {state}"])
            )
        time.sleep(1)
    raise TimeoutError(
        f"NiFi component at {path} did not reach state {desired_state}."
    )


def start_processor(token: str, processor_id: str) -> None:
    path = f"/processors/{processor_id}"
    processor = get_json(token, path)
    if processor["component"].get("state") == "RUNNING":
        return

    validation_errors = processor["component"].get("validationErrors", [])
    if validation_errors:
        raise RuntimeError(
            f"NiFi processor '{processor['component'].get('name')}' is invalid: "
            + "; ".join(validation_errors)
        )

    api_request(
        "PUT",
        f"{path}/run-status",
        token=token,
        payload={"revision": processor["revision"], "state": "RUNNING"},
    )
    wait_for_state(token, path, "RUNNING")


def provision_flow(token: str) -> None:
    service = create_controller_service(
        token,
        "SOC-STREAM Kafka Connection",
        KAFKA_CONNECTION_SERVICE,
        {
            "bootstrap.servers": "kafka:19092",
            "security.protocol": "PLAINTEXT",
        },
    )
    service_id = service["component"]["id"]

    source = create_processor(
        token,
        "SOC-STREAM List CIC-IDS2017 JSONL",
        PROCESSOR_TYPES["list"],
        {
            "Input Directory": NIFI_INPUT_DIRECTORY,
            "Input Directory Location": "Local",
            "File Filter": r".*\.jsonl",
            "Recurse Subdirectories": "false",
            "Minimum File Age": "0 sec",
            "Listing Strategy": "timestamps",
        },
        [],
        (100, 250),
        "10 sec",
    )
    fetch = create_processor(
        token,
        "SOC-STREAM Fetch CIC-IDS2017 JSONL",
        PROCESSOR_TYPES["fetch"],
        {
            "File to Fetch": "${absolute.path}/${filename}",
            "Completion Strategy": "None",
        },
        [],
        (350, 250),
    )
    transform = create_processor(
        token,
        "SOC-STREAM Add Ingestion Timestamp",
        PROCESSOR_TYPES["transform"],
        {
            "Replacement Strategy": "Regex Replace",
            "Search Value": r"\}$",
            "Replacement Value": (
                ',"source_file":"${filename}","ingestion_timestamp":"${now():format("yyyy-MM-dd'
                "'T'HH:mm:ss.SSSXXX"
                '")}"}'
            ),
            "Evaluation Mode": "Line-by-Line",
            "Line-by-Line Evaluation Mode": "All",
            "Character Set": "UTF-8",
        },
        ["failure"],
        (600, 250),
    )
    publish = create_processor(
        token,
        "SOC-STREAM Publish nifi-network-events",
        PROCESSOR_TYPES["publish"],
        {
            "Kafka Connection Service": service_id,
            "Topic Name": NIFI_TOPIC,
            "Message Demarcator": "\n",
        },
        ["success"],
        (850, 250),
    )
    error = create_processor(
        token,
        "SOC-STREAM Log NiFi Ingestion Errors",
        PROCESSOR_TYPES["error"],
        {
            "Log Level": "ERROR",
            "Log Message": "SOC-STREAM NiFi ingestion failed for ${filename}",
        },
        ["success"],
        (600, 500),
    )

    ensure_connection(
        token,
        source["component"]["id"],
        fetch["component"]["id"],
        ["success"],
    )
    ensure_connection(
        token,
        fetch["component"]["id"],
        transform["component"]["id"],
        ["success"],
    )
    ensure_connection(
        token,
        fetch["component"]["id"],
        error["component"]["id"],
        ["not.found", "permission.denied", "failure"],
    )
    ensure_connection(
        token,
        transform["component"]["id"],
        publish["component"]["id"],
        ["success"],
    )
    ensure_connection(
        token,
        transform["component"]["id"],
        error["component"]["id"],
        ["failure"],
    )
    ensure_connection(
        token,
        publish["component"]["id"],
        error["component"]["id"],
        ["failure"],
    )

    enable_controller_service(token, service_id)
    for processor in (error, publish, transform, fetch, source):
        start_processor(token, processor["component"]["id"])

    print(
        f"NiFi flow is running. JSONL files from {NIFI_INPUT_DIRECTORY} "
        f"are published to Kafka topic {NIFI_TOPIC}."
    )


def main() -> None:
    token = authenticate()
    provision_flow(token)


if __name__ == "__main__":
    main()
