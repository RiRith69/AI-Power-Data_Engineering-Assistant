"""Idempotent registration. The Connect worker resolves the CDC secret internally."""

import json
import os
import time
from pathlib import Path

import httpx

from debezium import TABLES

URL = "http://connect:8083/connectors/hrm-source"


def register():
    config = json.loads(Path(__file__).with_name("connector_config.json").read_text())
    config["database.dbname"] = os.environ["SOURCE_DB"]
    config["table.include.list"] = ",".join("public[.]" + t for t in TABLES)
    registered = False
    with httpx.Client(timeout=8) as client:
        for _ in range(90):
            try:
                if not registered:
                    old = client.get(URL + "/config")
                    if old.status_code != 200 or not config.items() <= old.json().items():
                        client.put(URL + "/config", json=config).raise_for_status()
                    registered = True
                info = client.get(URL + "/status").raise_for_status().json()
                states = [t["state"] for t in info["tasks"]]
                if info["connector"]["state"] == "RUNNING" and states == ["RUNNING"]:
                    print("hrm-source connector and task running")
                    return
                if "FAILED" in states or info["connector"]["state"] == "FAILED":
                    raise RuntimeError("CDC failed. Inspect the Connect service logs.")
            except httpx.HTTPError:
                pass
            time.sleep(2)
    raise RuntimeError("Connect registration timed out")


if __name__ == "__main__":
    register()
