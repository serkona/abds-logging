import os
import time
from uuid import uuid4

import requests

from scripts.kafka import wait

env = os.environ
host = f"http://{env['AIRFLOW_HOST']}:{env['AIRFLOW_PORT']}"
dag = host + "/api/v2/dags/file_ingest"


def load():
    with requests.Session() as session:
        response = session.post(host + "/auth/token", json={
            "username": env["AIRFLOW_USER"], "password": env["AIRFLOW_PASSWORD"],
        }, timeout=10)
        response.raise_for_status()
        session.headers["Authorization"] = "Bearer " + response.json()["access_token"]
        for _ in range(45):
            response = session.get(dag, timeout=10)
            if response.ok:
                break
            time.sleep(2)
        response.raise_for_status()
        session.patch(dag, json={"is_paused": False}, timeout=10).raise_for_status()
        run = "load-" + uuid4().hex
        url = dag + "/dagRuns"
        session.post(url, json={"dag_run_id": run, "logical_date": None}, timeout=10).raise_for_status()
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            response = session.get(f"{url}/{run}", timeout=10)
            response.raise_for_status()
            state = response.json()["state"]
            if state == "success":
                print(run, state)
                wait()
                return
            if state == "failed":
                raise RuntimeError(run)
            time.sleep(2)
        raise TimeoutError(run)


if __name__ == "__main__":
    load()
