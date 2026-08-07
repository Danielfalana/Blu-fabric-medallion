# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "warehouse": {
# META       "default_warehouse": "2e3e21f6-5f1a-402f-af18-cc67b8945f10",
# META       "known_warehouses": [
# META         {
# META           "id": "2e3e21f6-5f1a-402f-af18-cc67b8945f10"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

"""
ONE-TIME reset, run exactly once, for the SCD1/SCD2-upsert Gold migration.

Not part of the steady-state pipeline - notebooks/gold_transform.py (create-once,
never drop again) is the permanent artifact. This exists only because the *existing*
Gold tables were built under the old flat-key architecture (SK = raw business key,
full DROP+CREATE every run), which is incompatible with the new versioned SCD2 key
scheme (SK = BusinessKey * 10000 + Version) - old rows would confuse the new
version-number arithmetic. Per the user's explicit "one-time clean reset" decision
(the data accumulated so far was all repeated test/build-phase rebuilds, not real
production history), this drops every Gold table once so gold_transform.py's
create-once logic starts from a clean slate under the corrected design. After this
runs, Gold is never dropped again - flagged for cleanup once the migration is
verified, same treatment as the earlier _fix_hr_fact_duplicates.py one-off.
"""
import struct

import pyodbc
import notebookutils

GOLD_WH_SERVER = "f5lxhg36d4buvdqvhaz5wqlpbq-oemgco7xonju7h4g74a2oru7qy.datawarehouse.fabric.microsoft.com"
GOLD_WH_DATABASE = "gold_wh"
SQL_COPT_SS_ACCESS_TOKEN = 1256


def get_connection():
    token = notebookutils.credentials.getToken("https://database.windows.net/")
    token_bytes = token.encode("utf-16-le")
    token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    conn_str = (
        f"DRIVER={{ODBC Driver 18 for SQL Server}};"
        f"SERVER={GOLD_WH_SERVER};DATABASE={GOLD_WH_DATABASE};Encrypt=yes"
    )
    return pyodbc.connect(conn_str, attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_struct}, autocommit=True)


TABLES_TO_DROP = [
    "Fact.SalesTransaction", "Fact.PurchaseTransaction", "Fact.AbsentFact",
    "Fact.MisconductFact", "Fact.OvertimeFact",
    "Dim.Store", "Dim.Product", "Dim.Promotion", "Dim.POSChannel", "Dim.Customer",
    "Dim.Vendor", "Dim.Employee", "Dim.AbsentCategory", "Dim.Decision", "Dim.Misconduct",
    "Dim.[Date]", "Dim.[Time]",
]


def main():
    conn = get_connection()
    cur = conn.cursor()
    for table in TABLES_TO_DROP:
        object_name = table.replace("[", "").replace("]", "")
        cur.execute(f"IF OBJECT_ID('{object_name}') IS NOT NULL DROP TABLE {table}")
        print(f"Dropped (if existed): {table}")
    conn.close()
    print("One-time Gold reset complete - gold_transform.py will now rebuild everything fresh.")


main()
