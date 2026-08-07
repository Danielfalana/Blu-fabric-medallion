"""
One-time cleanup: Fact.AbsentFact/MisconductFact/OvertimeFact got doubled during the
Dim-surrogate-key migration (see sql/gold/03_facts.sql header for why - no duplicate
guard existed on these three yet at the time). Truncates just these three tables and
re-inserts from silver_lh's *current* full-history state (Silver's incremental filter
hadn't gone live yet when this is run, so it still holds everything) using the
now-guarded INSERT logic. Not part of the steady-state pipeline - runs once, then
notebooks/gold_transform.py (no truncate, guarded INSERT) is the permanent artifact.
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


ABSENT_INSERT = """
INSERT INTO Fact.AbsentFact (EmployeeSK, StoreSK, AbsentDateSK, AbsentHour, Absent_CategorySK, LoadDate)
SELECT
    em.EmployeeSK, st.StoreSK, dd.DateKey,
    CAST(a.AbsentHour AS INT), ac.Absent_CategorySK, SYSUTCDATETIME()
FROM silver_lh.Hr.Absent_Fact a
LEFT JOIN Dim.Employee em ON em.EmployeeID = CAST(a.EmployeeID AS INT)
LEFT JOIN Dim.Store st ON st.StoreID = CAST(a.StoreID AS INT)
LEFT JOIN Dim.[Date] dd ON dd.[Date] = a.AbsentDate
LEFT JOIN Dim.AbsentCategory ac ON ac.Absent_CategoryID = CAST(a.Absent_CategoryID AS INT);
"""

MISCONDUCT_INSERT = """
INSERT INTO Fact.MisconductFact (EmployeeSK, StoreSK, MisconductDateSK, MisconductSK, DecisionSK, LoadDate)
SELECT
    em.EmployeeSK, st.StoreSK, dd.DateKey, mc.MisconductSK, de.DecisionSK, SYSUTCDATETIME()
FROM silver_lh.Hr.Misconduct_Fact m
LEFT JOIN Dim.Employee em ON em.EmployeeID = CAST(m.EmployeeID AS INT)
LEFT JOIN Dim.Store st ON st.StoreID = CAST(m.StoreID AS INT)
LEFT JOIN Dim.[Date] dd ON dd.[Date] = m.MisconductDate
LEFT JOIN Dim.Misconduct mc ON mc.MisconductID = CAST(m.MisconductID AS INT)
LEFT JOIN Dim.Decision de ON de.DecisionID = CAST(m.DecisionID AS INT);
"""

OVERTIME_INSERT = """
INSERT INTO Fact.OvertimeFact (EmployeeSK, EmployeeName, OverTimeDateSK, Overtime_StartTimeSK, Overtime_EndTimeSK, LoadDate)
SELECT
    em.EmployeeSK, o.EmployeeName, dd.DateKey, dt1.TimeKey, dt2.TimeKey, SYSUTCDATETIME()
FROM silver_lh.Hr.Overtime_Fact o
LEFT JOIN Dim.Employee em ON em.EmployeeNo = o.EmployeeNo
LEFT JOIN Dim.[Date] dd ON dd.[Date] = o.OverTimeDate
LEFT JOIN Dim.[Time] dt1 ON dt1.[Hour] = o.Overtime_StartHour
LEFT JOIN Dim.[Time] dt2 ON dt2.[Hour] = o.Overtime_EndHour;
"""


def main():
    conn = get_connection()
    cur = conn.cursor()

    for table, insert_sql in [
        ("Fact.AbsentFact", ABSENT_INSERT),
        ("Fact.MisconductFact", MISCONDUCT_INSERT),
        ("Fact.OvertimeFact", OVERTIME_INSERT),
    ]:
        cur.execute(f"TRUNCATE TABLE {table}")
        cur.execute(insert_sql)
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        print(f"{table}: {cur.fetchone()[0]} rows after cleanup re-insert.")

    conn.close()
    print("HR fact duplicate cleanup complete.")


main()
