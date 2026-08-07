"""
REFERENCE COPY ONLY - DO NOT RUN THIS NOTEBOOK IN FABRIC.

This is a verbatim copy of scripts/bronze_load_files.py, deployed as a Fabric
Notebook item purely so the HR file-upload logic is visible from inside the
workspace/task flow (assigned to the "Low-volume data" Get Data task) for anyone
browsing the project - it is NOT part of the executable pipeline and was never run
from here.

It CANNOT succeed if run in Fabric: Fabric Notebooks execute on Fabric's own cloud
Spark compute, which has no access to the developer's local filesystem where the
raw HR CSVs live ("HR data files/" in this repo). There is no on-premises-gateway
equivalent for local file access - the files would need to be uploaded to somewhere
cloud-reachable first, which is exactly what this script itself does from the local
machine.

The actual upload runs from the developer's local machine:
    python scripts/bronze_load_files.py
requiring a live `az login` session - which doesn't exist in this Fabric workspace.

---

Original docstring from scripts/bronze_load_files.py:

Bronze layer loader for HR/departmental source files -> bronze_lh Files area.

Uploads the raw HR CSVs (and any other departmental Excel/CSV extracts) into the
Lakehouse's Files section exactly as-is, byte-for-byte, via OneLake's ADLS Gen2
REST API. No transformation, no renaming - this is the Bronze/Landing layer, so
fidelity to the original file is the point.

Layout: Files/hr/<original_filename> - mirrors the source, matches the plain
Tables/<TableName> naming used for the OLTP tables. No ingestion-date folder:
this is a one-time historical bulk load, not a recurring daily file drop, so a
bare calendar-date folder would misleadingly suggest "data for that one day"
rather than a full 2017-2026 historical extract. OneLake's own file metadata
(lastModified) already provides ingestion lineage without baking a date into
the path; if/when this becomes a genuinely recurring daily load, revisit with
a self-documenting Hive-style partition (ingestion_date=YYYY-MM-DD/) instead
of a bare date folder.

Usage (from the developer's local machine, not from Fabric):
    python bronze_load_files.py
"""
import datetime
import os
import subprocess

import requests

WORKSPACE_ID = "3b611871-73f7-4f53-9f86-ff01a7469f86"
LAKEHOUSE_ID = "c57c1630-f351-49ed-8b11-cb15406913f0"
ONELAKE_DFS_BASE = f"https://onelake.dfs.fabric.microsoft.com/{WORKSPACE_ID}/{LAKEHOUSE_ID}"

SOURCE_DIR = r"C:\Users\moyin\OneDrive\Documents\M Fabric Project\HR data files"
FILES = [
    "OvertimeData.csv",
    "absent_data.csv",
    "misconduct_trans.csv",
    "absent_category.csv",
    "hr_misconduct.csv",
    "hr_misconduct_decision.csv",
]



def get_storage_token():
    result = subprocess.run(
        ["az", "account", "get-access-token", "--resource", "https://storage.azure.com/",
         "--query", "accessToken", "-o", "tsv"],
        capture_output=True, text=True, shell=True,
    )
    token = result.stdout.strip()
    if not token:
        raise RuntimeError(f"Failed to get storage token: {result.stderr}")
    return token


def upload_file(local_path, remote_path, token, headers_base):
    size = os.path.getsize(local_path)
    print(f"[{os.path.basename(local_path)}] {size:,} bytes -> {remote_path}")

    create_url = f"{ONELAKE_DFS_BASE}/{remote_path}?resource=file"
    r = requests.put(create_url, headers=headers_base)
    if r.status_code not in (200, 201):
        raise RuntimeError(f"Create failed ({r.status_code}): {r.text}")

    with open(local_path, "rb") as f:
        data = f.read()

    append_url = f"{ONELAKE_DFS_BASE}/{remote_path}?action=append&position=0"
    r = requests.patch(append_url, headers={**headers_base, "Content-Type": "application/octet-stream"}, data=data)
    if r.status_code not in (200, 202):
        raise RuntimeError(f"Append failed ({r.status_code}): {r.text}")

    flush_url = f"{ONELAKE_DFS_BASE}/{remote_path}?action=flush&position={len(data)}"
    r = requests.patch(flush_url, headers=headers_base)
    if r.status_code not in (200, 200):
        pass
    if r.status_code not in (200, 201):
        raise RuntimeError(f"Flush failed ({r.status_code}): {r.text}")

    print(f"[{os.path.basename(local_path)}] done.")


def main():
    token = get_storage_token()
    headers_base = {"Authorization": f"Bearer {token}"}

    for fname in FILES:
        local_path = os.path.join(SOURCE_DIR, fname)
        if not os.path.exists(local_path):
            print(f"SKIP (not found): {fname}")
            continue
        remote_path = f"Files/hr/{fname}"
        upload_file(local_path, remote_path, token, headers_base)

    print("All HR source files uploaded.")


if __name__ == "__main__":
    main()
