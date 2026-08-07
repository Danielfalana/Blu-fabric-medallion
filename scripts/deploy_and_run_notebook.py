"""
Create (or update) a Fabric Notebook item from a local .py file, then trigger a
run and poll until it finishes. Uses the Tesca-Fabric-Automation service principal
(client credentials flow) via the Fabric REST API - same auth pattern as
fabric_create_item.py.

Usage: python deploy_and_run_notebook.py <local_py_path> <notebook_display_name>
"""
import base64
import json
import sys
import time

import requests

sys.path.insert(0, "scripts")
from fabric_create_item import get_fabric_token, WORKSPACE_ID  # noqa: E402


def build_ipynb(py_source):
    # Strip the `if __name__ == "__main__": main()` guard - Fabric's notebook
    # kernel doesn't reliably set __name__ to "__main__", so call main() directly.
    lines = py_source.splitlines()
    guard_idx = next((i for i, l in enumerate(lines) if l.startswith('if __name__')), None)
    if guard_idx is not None:
        lines = lines[:guard_idx] + ["main()"]
    source = "\n".join(lines)

    return {
        "nbformat": 4,
        "nbformat_minor": 5,
        "cells": [
            {
                "cell_type": "code",
                "source": source.splitlines(keepends=True),
                "outputs": [],
                "execution_count": None,
                "metadata": {},
            }
        ],
        "metadata": {
            "language_info": {"name": "python"},
        },
    }


def b64(obj_or_str):
    data = obj_or_str if isinstance(obj_or_str, (bytes, bytearray)) else obj_or_str.encode("utf-8")
    return base64.b64encode(data).decode("ascii")


def create_or_get_notebook(name, ipynb_dict, token):
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    # Check if it already exists.
    list_resp = requests.get(f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items", headers=headers)
    list_resp.raise_for_status()
    existing = next((i for i in list_resp.json()["value"] if i["displayName"] == name and i["type"] == "Notebook"), None)

    definition = {
        "format": "ipynb",
        "parts": [
            {
                "path": "notebook-content.ipynb",
                "payload": b64(json.dumps(ipynb_dict)),
                "payloadType": "InlineBase64",
            }
        ],
    }

    if existing:
        item_id = existing["id"]
        print(f"Notebook '{name}' already exists ({item_id}), updating definition...")
        resp = requests.post(
            f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{item_id}/updateDefinition",
            headers=headers, json={"definition": definition},
        )
        _handle_lro(resp, headers)
        return item_id

    print(f"Creating notebook '{name}'...")
    resp = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items",
        headers=headers, json={"displayName": name, "type": "Notebook", "definition": definition},
    )
    if resp.status_code == 201:
        return resp.json()["id"]
    result = _handle_lro(resp, headers)
    return result["id"] if result else None


def _handle_lro(resp, headers):
    if resp.status_code in (200, 201):
        return resp.json() if resp.text else None
    if resp.status_code == 202:
        op_url = resp.headers["Location"]
        retry_after = int(resp.headers.get("Retry-After", "2"))
        while True:
            time.sleep(retry_after)
            poll = requests.get(op_url, headers=headers)
            poll.raise_for_status()
            status = poll.json().get("status")
            print(f"  status: {status}")
            if status == "Succeeded":
                result_resp = requests.get(f"{op_url}/result", headers=headers)
                if result_resp.status_code == 200 and result_resp.text:
                    return result_resp.json()
                return None
            if status == "Failed":
                raise RuntimeError(f"Operation failed: {poll.json()}")
    raise RuntimeError(f"Unexpected response ({resp.status_code}): {resp.text}")


def run_notebook(item_id, token):
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{item_id}/jobs/instances?jobType=RunNotebook"
    resp = requests.post(url, headers=headers, json={})
    if resp.status_code not in (200, 202):
        raise RuntimeError(f"Failed to start run ({resp.status_code}): {resp.text}")
    job_url = resp.headers["Location"]
    print(f"Run started, polling {job_url} ...")
    while True:
        time.sleep(15)
        poll = requests.get(job_url, headers=headers)
        poll.raise_for_status()
        status = poll.json().get("status")
        print(f"  job status: {status}")
        if status in ("Completed", "Failed", "Cancelled", "Deduped"):
            return poll.json()


def main():
    if len(sys.argv) != 3:
        print("Usage: python deploy_and_run_notebook.py <local_py_path> <notebook_display_name>")
        sys.exit(1)
    py_path, name = sys.argv[1], sys.argv[2]

    with open(py_path, encoding="utf-8") as f:
        py_source = f.read()

    ipynb = build_ipynb(py_source)
    token = get_fabric_token()
    item_id = create_or_get_notebook(name, ipynb, token)
    print(f"Notebook item ID: {item_id}")

    result = run_notebook(item_id, token)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
