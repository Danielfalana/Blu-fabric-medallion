"""
Attach bronze_lh and silver_lh to the silver_transform Notebook's declared lakehouse
dependencies, so Fabric's workspace lineage view can actually draw a connection to it.

This does NOT change any transform logic - the notebook still reads/writes via
explicit abfss:// paths (needed since it touches two different Lakehouses). It only
adds the notebook-source METADATA header block Fabric uses to track "known/default
lakehouses" for a Notebook item, which is what the lineage graph reads from - a
Notebook created via the Items API with no such metadata (as this one originally
was) shows zero lineage connections, confirmed live (no defaultLakehouse property
on the item at all).
"""
import base64
import json
import sys
import time

import requests

sys.path.insert(0, "scripts")
from fabric_create_item import get_fabric_token, WORKSPACE_ID  # noqa: E402

NOTEBOOK_ID = "08254667-3354-4744-8619-46f8d9caf5d9"
BRONZE_LAKEHOUSE_ID = "c57c1630-f351-49ed-8b11-cb15406913f0"
SILVER_LAKEHOUSE_ID = "d8258430-89ae-44fe-a59d-660300de60ed"

LAKEHOUSE_METADATA_BLOCK = f'''# Fabric notebook source

# METADATA ********************

# META {{
# META   "kernel_info": {{
# META     "name": "synapse_pyspark"
# META   }},
# META   "dependencies": {{
# META     "lakehouse": {{
# META       "default_lakehouse": "{SILVER_LAKEHOUSE_ID}",
# META       "default_lakehouse_name": "silver_lh",
# META       "default_lakehouse_workspace_id": "{WORKSPACE_ID}",
# META       "known_lakehouses": [
# META         {{
# META           "id": "{BRONZE_LAKEHOUSE_ID}"
# META         }},
# META         {{
# META           "id": "{SILVER_LAKEHOUSE_ID}"
# META         }}
# META       ]
# META     }}
# META   }}
# META }}

'''


def get_headers():
    token = get_fabric_token()
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def wait_lro(resp, headers):
    if resp.status_code in (200, 201):
        return resp.json() if resp.text else None
    op_url = resp.headers["Location"]
    retry_after = int(resp.headers.get("Retry-After", "2"))
    while True:
        time.sleep(retry_after)
        poll = requests.get(op_url, headers=headers)
        poll.raise_for_status()
        status = poll.json().get("status")
        if status == "Succeeded":
            result = requests.get(f"{op_url}/result", headers=headers)
            return result.json() if result.text else None
        if status == "Failed":
            raise RuntimeError(f"Operation failed: {poll.json()}")


def main():
    headers = get_headers()

    resp = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{NOTEBOOK_ID}/getDefinition",
        headers=headers,
    )
    definition = wait_lro(resp, headers)["definition"]

    parts = definition["parts"]
    nb_part = next(p for p in parts if p["path"] == "notebook-content.py")
    content = base64.b64decode(nb_part["payload"]).decode("utf-8")

    if '"dependencies"' in content:
        print("Metadata block already present, nothing to do.")
        return

    # Replace the bare "# Fabric notebook source" header with the header + METADATA block.
    assert content.startswith("# Fabric notebook source"), "unexpected notebook source format"
    new_content = LAKEHOUSE_METADATA_BLOCK + content[len("# Fabric notebook source\n\n"):]

    nb_part["payload"] = base64.b64encode(new_content.encode("utf-8")).decode("ascii")
    nb_part["payloadType"] = "InlineBase64"

    update_resp = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{NOTEBOOK_ID}/updateDefinition",
        headers=headers, json={"definition": definition},
    )
    wait_lro(update_resp, headers)
    print("Notebook definition updated with lakehouse dependency metadata.")

    # Verify the item now reports a defaultLakehouse property.
    verify = requests.get(f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{NOTEBOOK_ID}", headers=headers)
    print(json.dumps(verify.json(), indent=2))


if __name__ == "__main__":
    main()
