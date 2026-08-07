"""
Shared helper for running T-SQL against gold_wh via the Fabric Warehouse SQL endpoint,
authenticated with the Tesca-Fabric-Automation service principal (Entra access token,
resource https://database.windows.net/.default) rather than the on-premises gateway -
Warehouse endpoints are reachable directly over the internet, no gateway involved.
"""
import struct

import pyodbc
import requests

TENANT_ID = "9b73572f-1f7e-4a03-8e15-3833db416f0c"
CLIENT_ID = "346722e7-60cc-42b6-ba84-bc779fc8e996"
GOLD_WH_SERVER = "f5lxhg36d4buvdqvhaz5wqlpbq-oemgco7xonju7h4g74a2oru7qy.datawarehouse.fabric.microsoft.com"
GOLD_WH_DATABASE = "gold_wh"
SQL_COPT_SS_ACCESS_TOKEN = 1256


def get_env_var(key):
    env_path = r"C:\Users\moyin\OneDrive\Documents\M Fabric Project\.env"
    with open(env_path, encoding="utf-8-sig") as f:
        for line in f:
            if line.startswith(f"{key}="):
                return line.strip().split("=", 1)[1]
    raise RuntimeError(f"{key} not found in .env")


def get_connection():
    client_secret = get_env_var("FABRIC_CLIENT_SECRET")
    token_resp = requests.post(
        f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token",
        data={"client_id": CLIENT_ID, "client_secret": client_secret,
              "scope": "https://database.windows.net/.default", "grant_type": "client_credentials"},
    )
    token_resp.raise_for_status()
    token = token_resp.json()["access_token"]
    token_bytes = token.encode("utf-16-le")
    token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    conn_str = (
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={GOLD_WH_SERVER};DATABASE={GOLD_WH_DATABASE};Encrypt=yes"
    )
    return pyodbc.connect(conn_str, attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_struct}, autocommit=True)


def run_script(sql_text, label=""):
    """Split on GO-style blank-line-separated statements aren't needed for pyodbc -
    run each semicolon-free batch as its own statement, splitting on a custom
    '\\n--BATCH--\\n' marker so multi-statement CREATE TABLE/INSERT blocks stay intact."""
    conn = get_connection()
    cur = conn.cursor()
    batches = [b.strip() for b in sql_text.split("--BATCH--") if b.strip()]
    for i, batch in enumerate(batches):
        try:
            cur.execute(batch)
            try:
                row = cur.fetchone()
                if row is not None:
                    print(f"[{label} batch {i+1}/{len(batches)}] -> {row}")
            except pyodbc.ProgrammingError:
                pass  # no result set (DDL/INSERT)
        except Exception as e:
            print(f"[{label} batch {i+1}/{len(batches)}] FAILED:\n{batch[:300]}\n{e}")
            raise
    conn.close()
    print(f"[{label}] {len(batches)} batches executed.")
