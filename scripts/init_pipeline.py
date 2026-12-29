import json
import os
import time
import sys
import subprocess

from pathlib import Path

import requests

CONNECT_URL = os.getenv(
    "CONNECT_URL",
    "http://connect:8083"
)

CONNECTOR_NAME = "cycling-postgres-connector"

CONFIG_PATH = (
    Path(__file__).resolve().parents[1]
    / "debezium"
    / "postgres-connector.json"
)


def register_connector():

    with open(CONFIG_PATH, encoding="utf-8") as file:
        config = json.load(file)

    url = (
        f"{CONNECT_URL}/connectors/"
        f"{CONNECTOR_NAME}/config"
    )

    existing = requests.get(url, timeout=15)

    if existing.status_code == 200 and all(
        existing.json().get(key) == value
        for key, value in config.items()
    ):
        print("Debezium connector already configured")

    else:
        response = requests.put(
            url,
            json=config,
            timeout=30
        )

        response.raise_for_status()

        print("Debezium connector registered")


def wait_for_connector():
    url = (
        f"{CONNECT_URL}/connectors/"
        "cycling-postgres-connector/status"
    )

    for attempt in range(90):
        try:
            response = requests.get(url, timeout=5)

            if response.status_code in (404, 409, 500, 502, 503, 504):
                print("Waiting for Debezium connector...")
                time.sleep(2)
                continue

            response.raise_for_status()

            status = response.json()

            connector_state = status["connector"]["state"]
            tasks = status.get("tasks", [])

            if (
                connector_state == "RUNNING"
                and tasks
                and all(task["state"] == "RUNNING" for task in tasks)
            ):
                print("Debezium connector is RUNNING")
                return

            if connector_state == "FAILED" or any(
                task["state"] == "FAILED" for task in tasks
            ):
                raise RuntimeError(f"Debezium failed: {status}")

            print(f"Waiting for connector: {connector_state}")

        except (requests.ConnectionError, requests.Timeout):
            print("Waiting for Kafka Connect API...")

        time.sleep(2)

    raise TimeoutError("Debezium connector did not start")


def main():

    register_connector()
    wait_for_connector()

    subprocess.run(
        [
            sys.executable,
            "/app/kafka/register_schemas.py"
        ],
        check=True
    )

    print("Pipeline initialization completed")


if __name__ == "__main__":
    main()