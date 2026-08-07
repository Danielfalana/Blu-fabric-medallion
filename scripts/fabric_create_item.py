"""
Create a Fabric workspace item (Lakehouse, Warehouse, etc.) via the Fabric REST API.

Uses the Tesca-Fabric-Automation service principal (client credentials flow) rather
than delegated az login, since "Service principals can use Fabric APIs" is enabled
on this tenant. Polls the long-running-operation endpoint until the item is created,
then prints its item ID (save this into .env for later scripts to reference).

Usage: python fabric_create_item.py <ItemName> <ItemType>
       ItemType is one of Fabric's item type strings, e.g. Lakehouse, Warehouse.
"""
import sys
import time

import requests

WORKSPACE_ID = "3b611871-73f7-4f53-9f86-ff01a7469f86"
TENANT_ID = "9b73572f-1f7e-4a03-8e15-3833db416f0c"
CLIENT_ID = "346722e7-60cc-42b6-ba84-bc779fc8e996"


def get_env_var(key):
    env_path = r"C:\Users\moyin\OneDrive\Documents\M Fabric Project\.env"
    with open(env_path, encoding="utf-8-sig") as f:
        for line in f:
            if line.startswith(f"{key}="):
                return line.strip().split("=", 1)[1]
    raise RuntimeError(f"{key} not found in .env")


def get_fabric_token():
    client_secret = get_env_var("FABRIC_CLIENT_SECRET")
    token_url = f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token"
    resp = requests.post(token_url, data={
        "client_id": CLIENT_ID,
        "client_secret": client_secret,
        "scope": "https://api.fabric.microsoft.com/.default",
        "grant_type": "client_credentials",
    })
    resp.raise_for_status()
    return resp.json()["access_token"]


def create_item(name, item_type, token):
    url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    body = {"displayName": name, "type": item_type}
    resp = requests.post(url, headers=headers, json=body)

    if resp.status_code == 201:
        item = resp.json()
        print(f"Created immediately: {item['id']}")
        return item

    if resp.status_code == 202:
        # Long-running operation - poll until it completes.
        op_url = resp.headers["Location"]
        retry_after = int(resp.headers.get("Retry-After", "2"))
        print(f"Creation in progress (LRO), polling {op_url} ...")
        while True:
            time.sleep(retry_after)
            poll = requests.get(op_url, headers=headers)
            poll.raise_for_status()
            status = poll.json().get("status")
            print(f"  status: {status}")
            if status == "Succeeded":
                result = requests.get(f"{op_url}/result", headers=headers)
                result.raise_for_status()
                item = result.json()
                print(f"Created: {item['id']}")
                return item
            if status == "Failed":
                raise RuntimeError(f"Item creation failed: {poll.json()}")

    raise RuntimeError(f"Unexpected response ({resp.status_code}): {resp.text}")


def main():
    if len(sys.argv) != 3:
        print("Usage: python fabric_create_item.py <ItemName> <ItemType>")
        sys.exit(1)
    name, item_type = sys.argv[1], sys.argv[2]
    token = get_fabric_token()
    create_item(name, item_type, token)


if __name__ == "__main__":
    main()
