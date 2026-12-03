import sys
from pathlib import Path
from unittest.mock import patch


ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR))

from ingestion.nifi.provision_flow import (
    ensure_connection,
    find_component,
    update_processor_properties,
)


def test_ensure_connection_reuses_an_existing_exact_connection():
    connection = {
        "component": {
            "source": {"id": "source-id"},
            "destination": {"id": "destination-id"},
            "selectedRelationships": ["success"],
        }
    }

    with (
        patch(
            "ingestion.nifi.provision_flow.get_root_flow",
            return_value={"connections": [connection]},
        ),
        patch("ingestion.nifi.provision_flow.api_request") as api_request,
    ):
        ensure_connection("token", "source-id", "destination-id", ["success"])

    api_request.assert_not_called()


def test_find_component_lists_controller_services_from_process_group():
    service = {
        "component": {
            "name": "SOC-STREAM Kafka Connection",
            "type": "org.apache.nifi.kafka.service.Kafka3ConnectionService",
        }
    }

    with patch(
        "ingestion.nifi.provision_flow.get_json",
        return_value={"controllerServices": [service]},
    ) as get_json:
        result = find_component("token", "controllerServices", service["component"]["name"])

    assert result is service
    get_json.assert_called_once_with(
        "token",
        "/flow/process-groups/root/controller-services",
    )


def test_update_processor_properties_preserves_unmanaged_configuration():
    processor = {
        "revision": {"version": 4},
        "component": {
            "id": "processor-id",
            "name": "SOC-STREAM Publish",
            "state": "STOPPED",
            "config": {
                "properties": {
                    "Topic Name": "old-topic",
                    "Message Demarcator": "\n",
                },
                "schedulingStrategy": "TIMER_DRIVEN",
                "schedulingPeriod": "0 sec",
                "autoTerminatedRelationships": ["success"],
            },
        },
    }

    with patch(
        "ingestion.nifi.provision_flow.api_request",
        return_value={"component": {"id": "processor-id"}},
    ) as api_request:
        update_processor_properties(
            "token",
            processor,
            {"Topic Name": "nifi-network-events"},
        )

    payload = api_request.call_args.kwargs["payload"]
    assert payload["revision"] == {"version": 4}
    assert payload["component"]["config"]["properties"] == {
        "Topic Name": "nifi-network-events",
        "Message Demarcator": "\n",
    }
    assert payload["component"]["config"]["schedulingPeriod"] == "0 sec"
