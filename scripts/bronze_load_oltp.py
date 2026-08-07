"""
Bronze layer loader for Tesca_ProjOLTP -> bronze_lh (direct OneLake write).

Bypasses the Fabric on-premises gateway entirely: queries the OLTP database directly
via pyodbc (using the scoped read-only login), then writes each table as a Delta table
straight into the Bronze Lakehouse's Tables area over OneLake's ADLS Gen2-compatible
endpoint, authenticated with a short-lived Storage-scoped Entra token.

Every row is tagged with _ingested_at (UTC load timestamp) and _source_system so
downstream Silver logic can tell Bronze data apart from anything else that might
land in the lakehouse later. No transformation happens here - Bronze must be a
faithful, unmodified copy of the source per the project's medallion rules.

Usage: python bronze_load_oltp.py [table_name ...]
       (no args = load all tables in TABLES)
"""
import datetime
import os
import subprocess
import sys

import pandas as pd
import pyodbc
from deltalake import write_deltalake

WORKSPACE_ID = "3b611871-73f7-4f53-9f86-ff01a7469f86"
LAKEHOUSE_ID = "c57c1630-f351-49ed-8b11-cb15406913f0"
ONELAKE_ACCOUNT = "onelake"

SQL_SERVER = "localhost"
SQL_DATABASE = "Tesca_ProjOLTP"
SQL_LOGIN = "svc_tesca_fabric_reader"

TABLES = [
    "Store", "Product", "Promotion", "POSChannel", "Customer",
    "Vendor", "Employee", "SalesTransaction", "PurchaseTransaction",
    # Normalized lookup tables - joined into the above via FK in the OLTP schema
    # (City/State under Store/Customer/Vendor, Department under Product,
    # PromotionType under Promotion, MaritalStatus under Employee). Missed in the
    # original Phase 3 load because they don't appear as their own row in the STTM
    # (the STTM lists target dimensions, not every source table) - confirmed via
    # a live INFORMATION_SCHEMA.TABLES query against Tesca_ProjOLTP, not assumed.
    "City", "State", "Department", "PromotionType", "MaritalStatus",
]


def get_sql_password():
    env_path = r"C:\Users\moyin\OneDrive\Documents\M Fabric Project\.env"
    with open(env_path, encoding="utf-8-sig") as f:
        for line in f:
            if line.startswith("SQL_PASSWORD="):
                return line.strip().split("=", 1)[1]
    raise RuntimeError("SQL_PASSWORD not found in .env")


def get_storage_token():
    # Reuses the already-authenticated az CLI session (mo.falz, tenant Dee).
    result = subprocess.run(
        ["az", "account", "get-access-token", "--resource", "https://storage.azure.com/",
         "--query", "accessToken", "-o", "tsv"],
        capture_output=True, text=True, shell=True,
    )
    token = result.stdout.strip()
    if not token:
        raise RuntimeError(f"Failed to get storage token: {result.stderr}")
    return token


CHUNK_ROWS = 150_000  # keeps each Parquet part small enough to avoid large single-PUT timeouts


def load_table(conn, table_name, token):
    print(f"[{table_name}] querying source...")
    df = pd.read_sql(f"SELECT * FROM dbo.{table_name}", conn)
    ingested_at = datetime.datetime.utcnow().isoformat()
    df["_ingested_at"] = ingested_at
    df["_source_system"] = "Tesca_ProjOLTP"
    print(f"[{table_name}] {len(df)} rows, writing to OneLake...")

    table_uri = (
        f"abfss://{WORKSPACE_ID}@{ONELAKE_ACCOUNT}.dfs.fabric.microsoft.com/"
        f"{LAKEHOUSE_ID}/Tables/{table_name}"
    )
    storage_options = {
        "bearer_token": token,
        "use_fabric_endpoint": "true",
    }

    if len(df) <= CHUNK_ROWS:
        write_deltalake(table_uri, df, mode="overwrite", storage_options=storage_options, schema_mode="overwrite")
    else:
        n_chunks = (len(df) + CHUNK_ROWS - 1) // CHUNK_ROWS
        for i in range(n_chunks):
            chunk = df.iloc[i * CHUNK_ROWS:(i + 1) * CHUNK_ROWS]
            mode = "overwrite" if i == 0 else "append"
            print(f"[{table_name}] writing chunk {i + 1}/{n_chunks} ({len(chunk)} rows, mode={mode})...")
            kwargs = {"schema_mode": "overwrite"} if mode == "overwrite" else {}
            write_deltalake(table_uri, chunk, mode=mode, storage_options=storage_options, **kwargs)
    print(f"[{table_name}] done.")


def main():
    tables = sys.argv[1:] if len(sys.argv) > 1 else TABLES
    password = get_sql_password()
    token = get_storage_token()

    conn_str = (
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={SQL_SERVER};DATABASE={SQL_DATABASE};"
        f"UID={SQL_LOGIN};PWD={password}"
    )
    conn = pyodbc.connect(conn_str)
    try:
        for t in tables:
            load_table(conn, t, token)
    finally:
        conn.close()
    print("All requested tables loaded.")


if __name__ == "__main__":
    main()
