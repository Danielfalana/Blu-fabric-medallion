"""Deploys the Blu department reports PBIR definition as a Fabric Report item.
Checks for an existing item by name first and uses updateDefinition if found -
create-then-poll otherwise (mirrors scripts/deploy_and_run_notebook.py's pattern).
Re-run this any time the PBIR under this folder changes (after re-running
generate_department_reports.py)."""
import base64
import pathlib
import sys
import time

import requests

sys.path.insert(0, r"C:\Users\moyin\OneDrive\Documents\M Fabric Project\scripts")
from fabric_create_item import get_fabric_token, WORKSPACE_ID

BASE = pathlib.Path(r"C:\Users\moyin\OneDrive\Documents\M Fabric Project\reports\Blu Department Reports")
DISPLAY_NAME = "Blu Department Reports"


def build_parts(base):
    parts = []
    for f in base.rglob("*"):
        if f.is_file():
            rel = f.relative_to(base).as_posix()
            payload = base64.b64encode(f.read_bytes()).decode("ascii")
            parts.append({"path": rel, "payload": payload, "payloadType": "InlineBase64"})
    return parts


def find_existing(headers):
    r = requests.get(f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/reports", headers=headers)
    for item in r.json().get("value", []):
        if item["displayName"] == DISPLAY_NAME:
            return item["id"]
    return None


def poll_lro(resp, headers):
    if resp.status_code == 202:
        op_url = resp.headers["Location"]
        retry_after = int(resp.headers.get("Retry-After", "2"))
        print("Polling LRO:", op_url)
        while True:
            time.sleep(retry_after)
            r = requests.get(op_url, headers=headers)
            status = r.json().get("status")
            print(" status:", status)
            if status in ("Succeeded", "Failed"):
                print(r.text[:5000])
                return status == "Succeeded"
    return resp.status_code in (200, 201)


def main():
    token = get_fabric_token()
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    parts = build_parts(BASE)
    print("Parts:", len(parts))

    existing_id = find_existing(headers)
    if existing_id:
        print(f"Existing report found ({existing_id}), updating definition...")
        resp = requests.post(
            f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/reports/{existing_id}/updateDefinition",
            headers=headers, json={"definition": {"parts": parts}},
        )
    else:
        print("No existing report found, creating...")
        resp = requests.post(
            f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/reports",
            headers=headers, json={"displayName": DISPLAY_NAME, "definition": {"parts": parts}},
        )
    print("Status:", resp.status_code)
    print("Body:", resp.text[:2000])
    ok = poll_lro(resp, headers)
    print("Succeeded" if ok else "Failed")


if __name__ == "__main__":
    main()
