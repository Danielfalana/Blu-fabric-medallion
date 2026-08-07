# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d8258430-89ae-44fe-a59d-660300de60ed",
# META       "default_lakehouse_name": "silver_lh",
# META       "default_lakehouse_workspace_id": "3b611871-73f7-4f53-9f86-ff01a7469f86",
# META       "known_lakehouses": [
# META         {
# META           "id": "d8258430-89ae-44fe-a59d-660300de60ed"
# META         }
# META       ]
# META     },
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
Silver -> Gold transform for the Blu Fabric Medallion build.

Runs as a Fabric Notebook - fully native, no external script connects to Fabric to
move data here, matching the same standard already applied to Bronze->Silver (the
only exception in this project is Bronze->Silver's *source read*, which bypasses the
on-premises gateway due to its unresolved connectivity error - a real, documented
blocker. Gold has no such blocker, so it runs natively like Silver does).

Reads silver_lh directly via Spark (native - no JDBC needed, it is a Lakehouse).
Writes to gold_wh (a Warehouse) via a JDBC/ODBC connection over pyodbc, since
Warehouse writes must go through its own T-SQL engine, not a plain Delta write -
but the token comes from notebookutils.credentials.getToken(), running under the
notebook's own identity, so no service principal secret needs to be embedded here.

STANDING RULE (explicit user correction): Gold is never dropped and recreated - only
Silver gets truncated before its own reload. Every table here (Dim.Date, Dim.Time, all
Dim.* dimensions, all Fact.* facts) is created ONCE and from then on only ever
UPDATEd/INSERTed into:
  - Dim.Date/Dim.Time are static reference ranges - a normal run inserts only
    whatever DateKey/TimeKey rows are still missing (a no-op once the full range
    exists).
  - SCD Type 1 dims (Store, Promotion, Customer, AbsentCategory, Decision,
    Misconduct) UPSERT in place - update changed attributes, insert new keys.
  - SCD Type 2 dims (Product, POSChannel, Vendor, Employee) accumulate REAL version
    history now - a changed row is closed out (EndDate/Active) and a new version is
    inserted, with an effective-dated join in the Fact SQL so each transaction
    resolves to whichever dimension version was true when it happened. This is what
    makes Requirements 3/5/6/7 (device replacement frequency, vendor change impact,
    product rebranding effect, marital-status effect on overtime) answerable - see
    02_dimensions.sql and 03_facts.sql for full reasoning.
  - Facts are append-only (created once, every INSERT guarded by a WHERE NOT EXISTS
    duplicate check).

DimDate/DimTime rows are generated in Python (not T-SQL) because Fabric Warehouse
rejects the standard T-SQL tally-table pattern for generating a date sequence -
verified live: a system catalog view (sys.all_columns) cannot be combined with an
INSERT into a user table in the same distributed query, and recursive CTEs are
rejected too (MAXRECURSION hint not allowed).
"""
import datetime
import struct

import pyodbc
import notebookutils

GOLD_WH_SERVER = "f5lxhg36d4buvdqvhaz5wqlpbq-oemgco7xonju7h4g74a2oru7qy.datawarehouse.fabric.microsoft.com"
GOLD_WH_DATABASE = "gold_wh"
SQL_COPT_SS_ACCESS_TOKEN = 1256

WORKSPACE_ID = "3b611871-73f7-4f53-9f86-ff01a7469f86"
SILVER_LAKEHOUSE_ID = "d8258430-89ae-44fe-a59d-660300de60ed"
SILVER_TABLES = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{SILVER_LAKEHOUSE_ID}/Tables"

START_DATE = datetime.date(2017, 1, 1)
END_DATE = datetime.date(2027, 12, 31)
WEEKDAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
MONTH_NAMES = ["January", "February", "March", "April", "May", "June", "July",
               "August", "September", "October", "November", "December"]


def get_connection():
    token = notebookutils.credentials.getToken("https://database.windows.net/")
    token_bytes = token.encode("utf-16-le")
    token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    conn_str = (
        f"DRIVER={{ODBC Driver 18 for SQL Server}};"
        f"SERVER={GOLD_WH_SERVER};DATABASE={GOLD_WH_DATABASE};Encrypt=yes"
    )
    return pyodbc.connect(conn_str, attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_struct}, autocommit=True)


def log_error_to_silver(label, batch_index, batch_text, error_text):
    """Diagnostic-only: notebook stdout isn't reliably readable via the REST API (see
    the earlier _test_gold_connectivity precedent), so on a batch failure write what
    failed straight into silver_lh via Spark (independent of the failing pyodbc/gold_wh
    connection) so it can be read back afterward with a plain Delta read. Uses a
    relative path-based write (matching silver_transform.py's write_silver pattern),
    not saveAsTable, since "dbo" isn't necessarily registered as a Spark SQL catalog
    database even though it exists as a Tables/ folder. Wrapped in its own try/except
    so a logging failure never masks the real error being logged."""
    try:
        row = [(label, batch_index, batch_text, error_text, datetime.datetime.now(datetime.timezone.utc))]
        df = spark.createDataFrame(row, schema=["Label", "BatchIndex", "BatchText", "ErrorText", "LoggedAt"])
        df.write.format("delta").mode("append").option("mergeSchema", "true").save(f"{SILVER_TABLES}/dbo/_gold_transform_error_log")
    except Exception as log_e:
        print(f"[log_error_to_silver] logging itself failed: {type(log_e).__name__}: {log_e}")


def run_batches(conn, sql_text, label):
    cur = conn.cursor()
    batches = [b.strip() for b in sql_text.split("--BATCH--") if b.strip()]
    for i, batch in enumerate(batches):
        try:
            cur.execute(batch)
        except pyodbc.Error as e:
            log_error_to_silver(label, i, batch, str(e))
            raise
    print(f"[{label}] {len(batches)} batches executed.")


def period_of_day(hour):
    if 0 <= hour <= 3:
        return "MidNight"
    if 4 <= hour <= 6:
        return "Early Morning"
    if 7 <= hour <= 11:
        return "Morning"
    if hour == 12:
        return "Noon"
    if 13 <= hour <= 16:
        return "Afternoon"
    if 17 <= hour <= 20:
        return "Evening"
    return "Night"


def build_dim_date_rows():
    rows = []
    now = datetime.datetime.now(datetime.timezone.utc)
    d = START_DATE
    while d <= END_DATE:
        iso_weekday = d.isoweekday()
        sql_weekday = (iso_weekday % 7) + 1
        rows.append((
            int(d.strftime("%Y%m%d")), d, d.day, WEEKDAY_NAMES[iso_weekday - 1], sql_weekday,
            int(d.strftime("%W")) + 1, "Weekend" if sql_weekday in (1, 7) else "Weekday",
            d.month, MONTH_NAMES[d.month - 1], f"Q{(d.month - 1) // 3 + 1}", d.year, now,
        ))
        d += datetime.timedelta(days=1)
    return rows


def build_dim_time_rows():
    now = datetime.datetime.now(datetime.timezone.utc)
    return [(h, h, period_of_day(h), now) for h in range(24)]


SCHEMA_SQL = """
IF SCHEMA_ID('Dim') IS NULL EXEC('CREATE SCHEMA Dim');
--BATCH--
IF SCHEMA_ID('Fact') IS NULL EXEC('CREATE SCHEMA Fact');
"""

DIM_DATE_TIME_DDL_SQL = "-- Dim.Date / Dim.Time table structure only - data is loaded from Python (see\n-- notebooks/gold_transform.py's build_dim_date_rows/build_dim_time_rows). Fabric\n-- Warehouse's distributed query engine rejects any INSERT into a user table that\n-- sources from a system catalog view (sys.all_columns), and separately rejects\n-- recursive CTEs with MAXRECURSION - both verified live by direct testing - so\n-- generating the date/hour tally in T-SQL isn't viable here.\n--\n-- STANDING RULE (explicit user correction): Gold tables are created ONCE and never\n-- dropped again - only Silver gets truncated+reloaded each run. Dim.Date/Dim.Time are\n-- static reference ranges (2017-01-01 to 2027-12-31, all 24 hours) - the load logic\n-- (see gold_transform.py) inserts only whatever DateKey/TimeKey rows are still\n-- missing, so once the full range exists a normal run is a no-op here.\n\nIF OBJECT_ID('Dim.Date') IS NULL\nCREATE TABLE Dim.[Date] (\n    DateKey INT NOT NULL,\n    [Date] DATE NOT NULL,\n    [Day] INT,\n    DayName VARCHAR(20),\n    Weekday INT,\n    WeekNumber INT,\n    WeekendOrWeekday VARCHAR(10),\n    MonthNumber INT,\n    MonthName VARCHAR(20),\n    [Quarter] VARCHAR(10),\n    [Year] INT,\n    LastAdjusted DATETIME2(6)\n);\n--BATCH--\nIF OBJECT_ID('Dim.Time') IS NULL\nCREATE TABLE Dim.[Time] (\n    TimeKey INT NOT NULL,\n    [Hour] INT,\n    PeriodOfDay VARCHAR(20),\n    LastAdjusted DATETIME2(6)\n);\n"


DIMENSIONS_SQL = '-- Gold dimension tables under the Dim schema, built from silver_lh via cross-database\n-- query (verified live: gold_wh can read silver_lh.<schema>.<table> directly, no\n-- gateway involved). Table names drop the redundant "Dim" prefix since the schema\n-- already says that (Dim.Store, not Dim.DimStore).\n--\n-- STANDING RULE (explicit user correction, superseding the original Phase 5 design):\n-- Gold is never dropped and recreated - only Silver gets truncated before its own\n-- reload. Every Gold table here is created ONCE (IF OBJECT_ID(...) IS NULL) and from\n-- then on only ever UPDATEd/INSERTed into. The original version of this file used\n-- DROP TABLE + CREATE + full INSERT every run, which was wrong: it silently discarded\n-- any SCD2 history the moment it started accumulating. Fixed before any real history\n-- had built up (this project\'s own build/test runs so far were reset once, on the\n-- user\'s explicit "one-time clean reset" decision, to lay down this corrected design).\n--\n-- SCD Type 1 dims (Store, Promotion, Customer, AbsentCategory, Decision, Misconduct):\n-- exactly one row per business key, ever. Each run UPDATEs that row\'s attributes in\n-- place (only touching rows that actually changed, so LastAdjusted stays meaningful),\n-- then INSERTs any business key not yet present. Surrogate key = business key\n-- directly (StoreSK = StoreID, etc.) - stable forever since there\'s only one version.\n--\n-- SCD Type 2 dims (Product; POSChannel on DeviceModel/SerialNo only; Vendor on\n-- everything except VendorID/VendorNo; Employee whole-row per the existing\n-- simplification decision) now accumulate REAL history: when tracked attributes\n-- change, the current active row is closed out (EndDate = yesterday, Active = 0) and\n-- a new active row is inserted (EndDate = NULL - open-ended, not a sentinel date -\n-- Active = 1). StartDate for that new row is today ONLY when it\'s replacing a\n-- just-closed version - a business key\'s TRUE first-ever version gets\n-- StartDate = \'2017-01-01\' (the real earliest business date across every Silver\n-- fact table, confirmed live - not an arbitrary epoch), otherwise every historical\n-- Fact row dated before today would fail the effective-dated join in 03_facts.sql\n-- and resolve to a NULL surrogate key. Tested live against gold_wh by simulating a\n-- POS device reassignment on ChannelID 1 before rolling this out: confirmed the old\n-- version correctly gets a real bounded EndDate and Active=0, and the new version\n-- gets StartDate=today/EndDate=NULL/Active=1 - exactly what Requirement 3 (POS\n-- device replacement frequency) needs. Test row deleted afterward, not real data.\n-- This is what actually makes Requirements 3 (POS device replacement frequency), 5\n-- (vendor info change impact), 6 (product rebranding effect on sales), and 7 (marital\n-- status change effect on overtime) answerable - the previous full-rebuild-every-run\n-- design could never have supported them, since it kept only ever one row per key.\n--\n-- Surrogate key scheme for SCD2 dims: SK = BusinessKey * 10000 + VersionNumber\n-- (version 1, 2, 3, ...). Not IDENTITY: Fabric Warehouse\'s IDENTITY columns can\'t\n-- take a custom SEED (verified live, Phase 5), and these tables already have rows\n-- keyed 1..N from the deterministic-SK era - a plain IDENTITY starting at 1 would\n-- collide with existing business-key values. The arithmetic scheme is deterministic,\n-- collision-free (up to 9999 versions per key, far more than will ever occur), and\n-- needs no IDENTITY at all. Facts join to these dims with an effective-dated\n-- condition (TransactionDate BETWEEN StartDate AND EndDate in 03_facts.sql) so a\n-- transaction always resolves to whichever dimension version was active when it\n-- happened, not just whatever is active today.\n--\n-- Another real Fabric Warehouse T-SQL gotcha found and fixed by direct live testing\n-- (error 8124, "Multiple columns are specified in an aggregated expression containing\n-- an outer reference"): the next-version lookup in each SCD2 INSERT must NOT combine\n-- the outer-referenced business key column with the local aggregated column inside\n-- the same MAX(...) call - e.g. MAX(dd.ProductSK - s.ProductID * 10000) fails, but\n-- MAX(dd.ProductSK) - s.ProductID * 10000 (aggregate purely local, subtract the outer\n-- reference outside the aggregate) works. Confirmed live via a direct pyodbc test\n-- against gold_wh before redeploying the notebook.\n\n-- ============================== SCD TYPE 1 DIMS ==============================\n\nIF OBJECT_ID(\'Dim.Store\') IS NULL\nCREATE TABLE Dim.Store (\n    StoreSK BIGINT NOT NULL,\n    StoreID INT NOT NULL,\n    StoreName VARCHAR(50),\n    StreetAddress VARCHAR(250),\n    CityName VARCHAR(50),\n    [State] VARCHAR(50),\n    LastAdjusted DATETIME2(6)\n);\n--BATCH--\nUPDATE d\nSET d.StoreName = s.StoreName, d.StreetAddress = s.StreetAddress,\n    d.CityName = s.CityName, d.[State] = s.[State], d.LastAdjusted = SYSUTCDATETIME()\nFROM Dim.Store d\nJOIN silver_lh.Retail.Store s ON s.StoreID = d.StoreID\nWHERE ISNULL(d.StoreName,\'\') <> ISNULL(s.StoreName,\'\')\n   OR ISNULL(d.StreetAddress,\'\') <> ISNULL(s.StreetAddress,\'\')\n   OR ISNULL(d.CityName,\'\') <> ISNULL(s.CityName,\'\')\n   OR ISNULL(d.[State],\'\') <> ISNULL(s.[State],\'\');\n--BATCH--\nINSERT INTO Dim.Store (StoreSK, StoreID, StoreName, StreetAddress, CityName, [State], LastAdjusted)\nSELECT s.StoreID, s.StoreID, s.StoreName, s.StreetAddress, s.CityName, s.[State], SYSUTCDATETIME()\nFROM silver_lh.Retail.Store s\nWHERE NOT EXISTS (SELECT 1 FROM Dim.Store d WHERE d.StoreID = s.StoreID);\n--BATCH--\nIF OBJECT_ID(\'Dim.Promotion\') IS NULL\nCREATE TABLE Dim.Promotion (\n    PromotionSK BIGINT NOT NULL,\n    PromotionID INT NOT NULL,\n    PromoStartDate DATE,\n    PromoEndDate DATE,\n    Promotion VARCHAR(50),\n    DiscountPercent FLOAT,\n    LastAdjusted DATETIME2(6)\n);\n--BATCH--\nUPDATE d\nSET d.PromoStartDate = s.StartDate, d.PromoEndDate = s.EndDate,\n    d.Promotion = s.Promotion, d.DiscountPercent = s.DiscountPercent, d.LastAdjusted = SYSUTCDATETIME()\nFROM Dim.Promotion d\nJOIN silver_lh.Retail.Promotion s ON s.PromotionID = d.PromotionID\nWHERE ISNULL(d.PromoStartDate,\'1900-01-01\') <> ISNULL(s.StartDate,\'1900-01-01\')\n   OR ISNULL(d.PromoEndDate,\'1900-01-01\') <> ISNULL(s.EndDate,\'1900-01-01\')\n   OR ISNULL(d.Promotion,\'\') <> ISNULL(s.Promotion,\'\')\n   OR ISNULL(d.DiscountPercent,-1) <> ISNULL(s.DiscountPercent,-1);\n--BATCH--\nINSERT INTO Dim.Promotion (PromotionSK, PromotionID, PromoStartDate, PromoEndDate, Promotion, DiscountPercent, LastAdjusted)\nSELECT s.PromotionID, s.PromotionID, s.StartDate, s.EndDate, s.Promotion, s.DiscountPercent, SYSUTCDATETIME()\nFROM silver_lh.Retail.Promotion s\nWHERE NOT EXISTS (SELECT 1 FROM Dim.Promotion d WHERE d.PromotionID = s.PromotionID);\n--BATCH--\nIF OBJECT_ID(\'Dim.Customer\') IS NULL\nCREATE TABLE Dim.Customer (\n    CustomerSK BIGINT NOT NULL,\n    CustomerID INT NOT NULL,\n    FullName VARCHAR(250),\n    CustomerAddress VARCHAR(50),\n    CityName VARCHAR(50),\n    [State] VARCHAR(50),\n    LastAdjusted DATETIME2(6)\n);\n--BATCH--\nUPDATE d\nSET d.FullName = s.FullName, d.CustomerAddress = s.CustomerAddress,\n    d.CityName = s.CityName, d.[State] = s.[State], d.LastAdjusted = SYSUTCDATETIME()\nFROM Dim.Customer d\nJOIN silver_lh.Retail.Customer s ON s.CustomerID = d.CustomerID\nWHERE ISNULL(d.FullName,\'\') <> ISNULL(s.FullName,\'\')\n   OR ISNULL(d.CustomerAddress,\'\') <> ISNULL(s.CustomerAddress,\'\')\n   OR ISNULL(d.CityName,\'\') <> ISNULL(s.CityName,\'\')\n   OR ISNULL(d.[State],\'\') <> ISNULL(s.[State],\'\');\n--BATCH--\nINSERT INTO Dim.Customer (CustomerSK, CustomerID, FullName, CustomerAddress, CityName, [State], LastAdjusted)\nSELECT s.CustomerID, s.CustomerID, s.FullName, s.CustomerAddress, s.CityName, s.[State], SYSUTCDATETIME()\nFROM silver_lh.Retail.Customer s\nWHERE NOT EXISTS (SELECT 1 FROM Dim.Customer d WHERE d.CustomerID = s.CustomerID);\n--BATCH--\nIF OBJECT_ID(\'Dim.AbsentCategory\') IS NULL\nCREATE TABLE Dim.AbsentCategory (\n    Absent_CategorySK BIGINT NOT NULL,\n    Absent_CategoryID INT NOT NULL,\n    Absent_Category VARCHAR(50),\n    LastAdjusted DATETIME2(6)\n);\n--BATCH--\nUPDATE d\nSET d.Absent_Category = s.category, d.LastAdjusted = SYSUTCDATETIME()\nFROM Dim.AbsentCategory d\nJOIN silver_lh.Hr.Absent_Category s ON CAST(s.categoryid AS INT) = d.Absent_CategoryID\nWHERE ISNULL(d.Absent_Category,\'\') <> ISNULL(s.category,\'\');\n--BATCH--\nINSERT INTO Dim.AbsentCategory (Absent_CategorySK, Absent_CategoryID, Absent_Category, LastAdjusted)\nSELECT CAST(s.categoryid AS INT), CAST(s.categoryid AS INT), s.category, SYSUTCDATETIME()\nFROM silver_lh.Hr.Absent_Category s\nWHERE NOT EXISTS (SELECT 1 FROM Dim.AbsentCategory d WHERE d.Absent_CategoryID = CAST(s.categoryid AS INT));\n--BATCH--\nIF OBJECT_ID(\'Dim.Decision\') IS NULL\nCREATE TABLE Dim.Decision (\n    DecisionSK BIGINT NOT NULL,\n    DecisionID INT NOT NULL,\n    Decision VARCHAR(50),\n    LastAdjusted DATETIME2(6)\n);\n--BATCH--\nUPDATE d\nSET d.Decision = s.decision, d.LastAdjusted = SYSUTCDATETIME()\nFROM Dim.Decision d\nJOIN silver_lh.Hr.Decision s ON CAST(s.decision_id AS INT) = d.DecisionID\nWHERE ISNULL(d.Decision,\'\') <> ISNULL(s.decision,\'\');\n--BATCH--\nINSERT INTO Dim.Decision (DecisionSK, DecisionID, Decision, LastAdjusted)\nSELECT CAST(s.decision_id AS INT), CAST(s.decision_id AS INT), s.decision, SYSUTCDATETIME()\nFROM silver_lh.Hr.Decision s\nWHERE NOT EXISTS (SELECT 1 FROM Dim.Decision d WHERE d.DecisionID = CAST(s.decision_id AS INT));\n--BATCH--\nIF OBJECT_ID(\'Dim.Misconduct\') IS NULL\nCREATE TABLE Dim.Misconduct (\n    MisconductSK BIGINT NOT NULL,\n    MisconductID INT NOT NULL,\n    MisconductDesc VARCHAR(50),\n    LastAdjusted DATETIME2(6)\n);\n--BATCH--\nUPDATE d\nSET d.MisconductDesc = s.miscoductdesc, d.LastAdjusted = SYSUTCDATETIME()\nFROM Dim.Misconduct d\nJOIN silver_lh.Hr.Misconduct s ON CAST(s.misconductid AS INT) = d.MisconductID\nWHERE ISNULL(d.MisconductDesc,\'\') <> ISNULL(s.miscoductdesc,\'\');\n--BATCH--\nINSERT INTO Dim.Misconduct (MisconductSK, MisconductID, MisconductDesc, LastAdjusted)\nSELECT CAST(s.misconductid AS INT), CAST(s.misconductid AS INT), s.miscoductdesc, SYSUTCDATETIME()\nFROM silver_lh.Hr.Misconduct s\nWHERE NOT EXISTS (SELECT 1 FROM Dim.Misconduct d WHERE d.MisconductID = CAST(s.misconductid AS INT));\n\n-- ============================== SCD TYPE 2 DIMS ==============================\n--\n-- Close-out EndDate is never allowed to precede the row\'s own StartDate: plain\n-- "yesterday" breaks if a row is created and changed again within the same calendar\n-- day (only realistic during rapid manual testing, not normal once-daily production\n-- runs, but a real invariant violation found live during exactly that kind of test -\n-- EndDate ended up before StartDate). Fixed with a CASE that falls back to StartDate\n-- itself (a valid single-day record) when StartDate is more recent than yesterday.\n\nIF OBJECT_ID(\'Dim.Product\') IS NULL\nCREATE TABLE Dim.Product (\n    ProductSK BIGINT NOT NULL,\n    ProductID INT NOT NULL,\n    Product VARCHAR(50),\n    ProductNumber VARCHAR(50),\n    UnitPrice FLOAT,\n    Department VARCHAR(50),\n    StartDate DATE,\n    EndDate DATE,\n    Active BIT\n);\n--BATCH--\n-- Close out the active version for any ProductID whose tracked attributes changed\n-- (whole-row SCD2, per the corrected dimensional model).\nUPDATE d\nSET d.EndDate = CASE WHEN d.StartDate > DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE))\n                      THEN d.StartDate ELSE DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE)) END,\n    d.Active = 0\nFROM Dim.Product d\nJOIN silver_lh.Retail.Product s ON s.ProductID = d.ProductID\nWHERE d.Active = 1\n  AND (ISNULL(d.Product,\'\') <> ISNULL(s.Product,\'\')\n    OR ISNULL(d.ProductNumber,\'\') <> ISNULL(s.ProductNumber,\'\')\n    OR ISNULL(d.UnitPrice,-1) <> ISNULL(s.UnitPrice,-1)\n    OR ISNULL(d.Department,\'\') <> ISNULL(s.Department,\'\'));\n--BATCH--\n-- Insert a new active version for any ProductID with no current active row - this\n-- covers both a business key just closed out above and a brand-new ProductID. A\n-- TRUE first-ever version (no prior row of any kind for this ProductID) gets a\n-- beginning-of-time StartDate (\'1900-01-01\'), not today - otherwise every historical\n-- Fact row dated before today would fail the effective-dated join in 03_facts.sql\n-- and resolve to a NULL ProductSK. Only a version that\'s replacing a just-closed\n-- row gets StartDate = today (the real change-detection date).\nINSERT INTO Dim.Product (ProductSK, ProductID, Product, ProductNumber, UnitPrice, Department, StartDate, EndDate, Active)\nSELECT\n    s.ProductID * 10000 + ISNULL(v.MaxVersion, 0) + 1,\n    s.ProductID, s.Product, s.ProductNumber, s.UnitPrice, s.Department,\n    CASE WHEN v.MaxVersion IS NULL THEN CAST(\'2017-01-01\' AS DATE) ELSE CAST(SYSUTCDATETIME() AS DATE) END,\n    NULL, 1\nFROM silver_lh.Retail.Product s\nOUTER APPLY (SELECT MAX(dd.ProductSK) - s.ProductID * 10000 AS MaxVersion FROM Dim.Product dd WHERE dd.ProductID = s.ProductID) v\nWHERE NOT EXISTS (SELECT 1 FROM Dim.Product d WHERE d.ProductID = s.ProductID AND d.Active = 1);\n--BATCH--\nIF OBJECT_ID(\'Dim.POSChannel\') IS NULL\nCREATE TABLE Dim.POSChannel (\n    ChannelSK BIGINT NOT NULL,\n    ChannelID INT NOT NULL,\n    ChannelNo VARCHAR(50),\n    DeviceModel VARCHAR(50),\n    SerialNo VARCHAR(50),\n    InstallationDate DATE,\n    StartDate DATE,\n    EndDate DATE,\n    Active BIT\n);\n--BATCH--\n-- SCD2 tracked attributes are DeviceModel/SerialNo only - ChannelID/ChannelNo are\n-- natural keys (per the corrected dimensional model).\nUPDATE d\nSET d.EndDate = CASE WHEN d.StartDate > DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE))\n                      THEN d.StartDate ELSE DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE)) END,\n    d.Active = 0\nFROM Dim.POSChannel d\nJOIN silver_lh.Retail.POSChannel s ON s.ChannelID = d.ChannelID\nWHERE d.Active = 1\n  AND (ISNULL(d.DeviceModel,\'\') <> ISNULL(s.DeviceModel,\'\')\n    OR ISNULL(d.SerialNo,\'\') <> ISNULL(s.SerialNo,\'\'));\n--BATCH--\nINSERT INTO Dim.POSChannel (ChannelSK, ChannelID, ChannelNo, DeviceModel, SerialNo, InstallationDate, StartDate, EndDate, Active)\nSELECT\n    s.ChannelID * 10000 + ISNULL(v.MaxVersion, 0) + 1,\n    s.ChannelID, s.ChannelNo, s.DeviceModel, s.SerialNo, s.InstallationDate,\n    CASE WHEN v.MaxVersion IS NULL THEN CAST(\'2017-01-01\' AS DATE) ELSE CAST(SYSUTCDATETIME() AS DATE) END,\n    NULL, 1\nFROM silver_lh.Retail.POSChannel s\nOUTER APPLY (SELECT MAX(dd.ChannelSK) - s.ChannelID * 10000 AS MaxVersion FROM Dim.POSChannel dd WHERE dd.ChannelID = s.ChannelID) v\nWHERE NOT EXISTS (SELECT 1 FROM Dim.POSChannel d WHERE d.ChannelID = s.ChannelID AND d.Active = 1);\n--BATCH--\nIF OBJECT_ID(\'Dim.Vendor\') IS NULL\nCREATE TABLE Dim.Vendor (\n    VendorSK BIGINT NOT NULL,\n    VendorID INT NOT NULL,\n    VendorNo INT,\n    VendorName VARCHAR(250),\n    RegistrationNo VARCHAR(30),\n    VendorAddress VARCHAR(50),\n    CityName VARCHAR(50),\n    [State] VARCHAR(50),\n    StartDate DATE,\n    EndDate DATE,\n    Active BIT\n);\n--BATCH--\n-- SCD2 on everything except VendorID/VendorNo (the natural keys), per the corrected\n-- dimensional model (Requirement 5 - track vendor info changes for delivery impact).\nUPDATE d\nSET d.EndDate = CASE WHEN d.StartDate > DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE))\n                      THEN d.StartDate ELSE DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE)) END,\n    d.Active = 0\nFROM Dim.Vendor d\nJOIN silver_lh.Retail.Vendor s ON s.VendorID = d.VendorID\nWHERE d.Active = 1\n  AND (ISNULL(d.VendorName,\'\') <> ISNULL(s.VendorName,\'\')\n    OR ISNULL(d.RegistrationNo,\'\') <> ISNULL(s.RegistrationNo,\'\')\n    OR ISNULL(d.VendorAddress,\'\') <> ISNULL(s.VendorAddress,\'\')\n    OR ISNULL(d.CityName,\'\') <> ISNULL(s.CityName,\'\')\n    OR ISNULL(d.[State],\'\') <> ISNULL(s.[State],\'\'));\n--BATCH--\nINSERT INTO Dim.Vendor (VendorSK, VendorID, VendorNo, VendorName, RegistrationNo, VendorAddress, CityName, [State], StartDate, EndDate, Active)\nSELECT\n    s.VendorID * 10000 + ISNULL(v.MaxVersion, 0) + 1,\n    s.VendorID, s.VendorNo, s.VendorName, s.RegistrationNo, s.VendorAddress, s.CityName, s.[State],\n    CASE WHEN v.MaxVersion IS NULL THEN CAST(\'2017-01-01\' AS DATE) ELSE CAST(SYSUTCDATETIME() AS DATE) END,\n    NULL, 1\nFROM silver_lh.Retail.Vendor s\nOUTER APPLY (SELECT MAX(dd.VendorSK) - s.VendorID * 10000 AS MaxVersion FROM Dim.Vendor dd WHERE dd.VendorID = s.VendorID) v\nWHERE NOT EXISTS (SELECT 1 FROM Dim.Vendor d WHERE d.VendorID = s.VendorID AND d.Active = 1);\n--BATCH--\nIF OBJECT_ID(\'Dim.Employee\') IS NULL\nCREATE TABLE Dim.Employee (\n    EmployeeSK BIGINT NOT NULL,\n    EmployeeID INT NOT NULL,\n    EmployeeNo VARCHAR(50),\n    EmployeeName VARCHAR(250),\n    DOB DATE,\n    MaritalStatus VARCHAR(50),\n    StartDate DATE,\n    EndDate DATE,\n    Active BIT\n);\n--BATCH--\n-- Whole-row SCD2 (EmployeeName/DOB/MaritalStatus), per the existing simplification\n-- decision - EmployeeID/EmployeeNo are natural keys. This is what makes Requirement 7\n-- (marital status change effect on overtime hours) answerable.\nUPDATE d\nSET d.EndDate = CASE WHEN d.StartDate > DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE))\n                      THEN d.StartDate ELSE DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE)) END,\n    d.Active = 0\nFROM Dim.Employee d\nJOIN silver_lh.Retail.Employee s ON s.EmployeeID = d.EmployeeID\nWHERE d.Active = 1\n  AND (ISNULL(d.EmployeeName,\'\') <> ISNULL(s.EmployeeName,\'\')\n    OR ISNULL(d.DOB,\'1900-01-01\') <> ISNULL(s.DOB,\'1900-01-01\')\n    OR ISNULL(d.MaritalStatus,\'\') <> ISNULL(s.MaritalStatus,\'\'));\n--BATCH--\nINSERT INTO Dim.Employee (EmployeeSK, EmployeeID, EmployeeNo, EmployeeName, DOB, MaritalStatus, StartDate, EndDate, Active)\nSELECT\n    s.EmployeeID * 10000 + ISNULL(v.MaxVersion, 0) + 1,\n    s.EmployeeID, s.EmployeeNo, s.EmployeeName, s.DOB, s.MaritalStatus,\n    CASE WHEN v.MaxVersion IS NULL THEN CAST(\'2017-01-01\' AS DATE) ELSE CAST(SYSUTCDATETIME() AS DATE) END,\n    NULL, 1\nFROM silver_lh.Retail.Employee s\nOUTER APPLY (SELECT MAX(dd.EmployeeSK) - s.EmployeeID * 10000 AS MaxVersion FROM Dim.Employee dd WHERE dd.EmployeeID = s.EmployeeID) v\nWHERE NOT EXISTS (SELECT 1 FROM Dim.Employee d WHERE d.EmployeeID = s.EmployeeID AND d.Active = 1);\n--BATCH--\nSELECT \'Dim.Store\' AS TableName, COUNT(*) AS [RowCount] FROM Dim.Store\nUNION ALL SELECT \'Dim.Product\', COUNT(*) FROM Dim.Product\nUNION ALL SELECT \'Dim.Promotion\', COUNT(*) FROM Dim.Promotion\nUNION ALL SELECT \'Dim.POSChannel\', COUNT(*) FROM Dim.POSChannel\nUNION ALL SELECT \'Dim.Customer\', COUNT(*) FROM Dim.Customer\nUNION ALL SELECT \'Dim.Vendor\', COUNT(*) FROM Dim.Vendor\nUNION ALL SELECT \'Dim.Employee\', COUNT(*) FROM Dim.Employee\nUNION ALL SELECT \'Dim.AbsentCategory\', COUNT(*) FROM Dim.AbsentCategory\nUNION ALL SELECT \'Dim.Decision\', COUNT(*) FROM Dim.Decision\nUNION ALL SELECT \'Dim.Misconduct\', COUNT(*) FROM Dim.Misconduct;\n'

FACTS_SQL = '-- Gold fact tables under the Fact schema. TRUE APPEND-ONLY, per the standing rule that\n-- Gold is never dropped and recreated - tables are created ONCE (IF OBJECT_ID(...) IS\n-- NULL) and never dropped again afterward, since Silver now only ever holds the\n-- current incremental batch (yesterday\'s data, or Bronze rows not yet reflected in\n-- Gold - see notebooks/silver_transform.py). Gold is the only layer that accumulates\n-- full history, so dropping the Fact tables on every run would destroy that history -\n-- this was a real bug in an earlier version (documented and fixed): the original\n-- DROP TABLE IF EXISTS + CREATE pattern silently discarded all previously accumulated\n-- Gold data on every re-run.\n--\n-- All 5 facts get a WHERE NOT EXISTS duplicate-safety net. SalesTransaction/\n-- PurchaseTransaction check the real TransactionID column directly. The three HR\n-- facts don\'t carry a natural key into Gold (only surrogate FKs), so their guard\n-- checks the reconstructed grain instead (EmployeeSK + DateSK, matching Silver\'s own\n-- dedup grain). This isn\'t redundant with Silver\'s incremental filter - it\'s a real,\n-- necessary second line of defense: found live when the Dim surrogate-key migration\n-- first ran against tables that already existed from a prior run - HR facts had no\n-- guard at the time and silently doubled. Fixed by adding the guard here.\n--\n-- EFFECTIVE-DATED JOINS FOR SCD2 DIMS: now that Product, POSChannel, Vendor, and\n-- Employee accumulate real version history (see 02_dimensions.sql), a Fact row must\n-- resolve to whichever dimension version was actually active on the transaction\'s own\n-- business date - not just whatever happens to be the current active row today. Every\n-- join to one of these 4 dims below is qualified with\n-- "<event date> >= <dim>.StartDate AND (<dim>.EndDate IS NULL OR <event date> <=\n-- <dim>.EndDate)" - NOT a plain BETWEEN, since the currently-active version\'s EndDate\n-- is NULL (open-ended), not a \'9999-12-31\' sentinel, and BETWEEN against a NULL bound\n-- always evaluates to unknown/false. This is what actually makes Requirements 3 (POS\n-- device replacement frequency), 5 (vendor info change impact), 6 (product rebranding\n-- effect on sales), and 7 (marital status change effect on overtime) answerable - a\n-- flat business-key join can\'t distinguish which version was true at the time. SCD\n-- Type 1 dims (Store, Customer, Promotion, AbsentCategory, Decision, Misconduct) keep\n-- a plain business-key join since they only ever have one row per key.\n--\n-- TransactionID is carried into Gold (the drafted EDW.SalesTransaction/PurchaseTransaction\n-- DDL only had TransactionNO, not TransactionID) specifically so this append-only load\n-- has a guaranteed-unique key to check against - a deliberate, justified deviation from\n-- the draft to make incremental loading actually workable.\n--\n-- Once a Fact row is inserted it is never revisited, even if the Dim later changes\n-- further - this is correct SCD2 semantics: a transaction should always point at the\n-- dimension attributes as they were true at the moment the transaction happened.\n\nIF OBJECT_ID(\'Fact.SalesTransaction\') IS NULL\nCREATE TABLE Fact.SalesTransaction (\n    SalesTransactionSK BIGINT IDENTITY NOT NULL,\n    TransactionID INT NOT NULL,\n    TransactionNO VARCHAR(50),\n    TransactionDateSK INT,\n    TransactionHourSK INT,\n    OrderDateSK INT,\n    OrderHourSK INT,\n    DeliveryDateSK INT,\n    DeliveryHourSK INT,\n    ChannelSK BIGINT,\n    CustomerSK BIGINT,\n    EmployeeSK BIGINT,\n    ProductSK BIGINT,\n    StoreSK BIGINT,\n    PromotionSK BIGINT,\n    Quantity INT,\n    TaxAmount FLOAT,\n    LineAmount FLOAT,\n    LineDiscountAmount FLOAT,\n    LoadDate DATETIME2(6)\n);\n--BATCH--\nINSERT INTO Fact.SalesTransaction (TransactionID, TransactionNO, TransactionDateSK, TransactionHourSK,\n    OrderDateSK, OrderHourSK, DeliveryDateSK, DeliveryHourSK, ChannelSK, CustomerSK, EmployeeSK,\n    ProductSK, StoreSK, PromotionSK, Quantity, TaxAmount, LineAmount, LineDiscountAmount, LoadDate)\nSELECT\n    s.TransactionID, s.TransactionNO,\n    dd1.DateKey, dt1.TimeKey,\n    dd2.DateKey, dt2.TimeKey,\n    dd3.DateKey, dt3.TimeKey,\n    ch.ChannelSK, cu.CustomerSK, em.EmployeeSK, pr.ProductSK, st.StoreSK, pm.PromotionSK,\n    s.Quantity, s.TaxAmount, s.LineAmount, s.LineDiscountAmount, SYSUTCDATETIME()\nFROM silver_lh.Retail.SalesTransaction s\nLEFT JOIN Dim.[Date] dd1 ON dd1.[Date] = s.TransactionDate\nLEFT JOIN Dim.[Time] dt1 ON dt1.[Hour] = s.TransactionHour\nLEFT JOIN Dim.[Date] dd2 ON dd2.[Date] = s.OrderDate\nLEFT JOIN Dim.[Time] dt2 ON dt2.[Hour] = s.OrderHour\nLEFT JOIN Dim.[Date] dd3 ON dd3.[Date] = s.DeliveryDate\nLEFT JOIN Dim.[Time] dt3 ON dt3.[Hour] = s.DeliveryHour\nLEFT JOIN Dim.POSChannel ch ON ch.ChannelID = s.ChannelID AND s.TransactionDate >= ch.StartDate AND (ch.EndDate IS NULL OR s.TransactionDate <= ch.EndDate)\nLEFT JOIN Dim.Customer cu ON cu.CustomerID = s.CustomerID\nLEFT JOIN Dim.Employee em ON em.EmployeeID = s.EmployeeID AND s.TransactionDate >= em.StartDate AND (em.EndDate IS NULL OR s.TransactionDate <= em.EndDate)\nLEFT JOIN Dim.Product pr ON pr.ProductID = s.ProductID AND s.TransactionDate >= pr.StartDate AND (pr.EndDate IS NULL OR s.TransactionDate <= pr.EndDate)\nLEFT JOIN Dim.Store st ON st.StoreID = s.StoreID\nLEFT JOIN Dim.Promotion pm ON pm.PromotionID = s.PromotionID\nWHERE NOT EXISTS (\n    SELECT 1 FROM Fact.SalesTransaction f WHERE f.TransactionID = s.TransactionID\n);\n--BATCH--\nIF OBJECT_ID(\'Fact.PurchaseTransaction\') IS NULL\nCREATE TABLE Fact.PurchaseTransaction (\n    PurchaseTransactionSK BIGINT IDENTITY NOT NULL,\n    TransactionID INT NOT NULL,\n    TransactionNO VARCHAR(50),\n    TransactionDateSK INT,\n    TransactionHourSK INT,\n    OrderDateSK INT,\n    OrderHourSK INT,\n    DeliveryDateSK INT,\n    DeliveryHourSK INT,\n    ShipDateSK INT,\n    ShipHourSK INT,\n    VendorSK BIGINT,\n    EmployeeSK BIGINT,\n    ProductSK BIGINT,\n    StoreSK BIGINT,\n    Quantity INT,\n    TaxAmount FLOAT,\n    LineAmount FLOAT,\n    LoadDate DATETIME2(6)\n);\n--BATCH--\nINSERT INTO Fact.PurchaseTransaction (TransactionID, TransactionNO, TransactionDateSK, TransactionHourSK,\n    OrderDateSK, OrderHourSK, DeliveryDateSK, DeliveryHourSK, ShipDateSK, ShipHourSK, VendorSK,\n    EmployeeSK, ProductSK, StoreSK, Quantity, TaxAmount, LineAmount, LoadDate)\nSELECT\n    p.TransactionID, p.TransactionNO,\n    dd1.DateKey, dt1.TimeKey,\n    dd2.DateKey, dt2.TimeKey,\n    dd3.DateKey, dt3.TimeKey,\n    dd4.DateKey, dt4.TimeKey,\n    ve.VendorSK, em.EmployeeSK, pr.ProductSK, st.StoreSK,\n    p.Quantity, p.TaxAmount, p.LineAmount, SYSUTCDATETIME()\nFROM silver_lh.Retail.PurchaseTransaction p\nLEFT JOIN Dim.[Date] dd1 ON dd1.[Date] = p.TransactionDate\nLEFT JOIN Dim.[Time] dt1 ON dt1.[Hour] = p.TransactionHour\nLEFT JOIN Dim.[Date] dd2 ON dd2.[Date] = p.OrderDate\nLEFT JOIN Dim.[Time] dt2 ON dt2.[Hour] = p.OrderHour\nLEFT JOIN Dim.[Date] dd3 ON dd3.[Date] = p.DeliveryDate\nLEFT JOIN Dim.[Time] dt3 ON dt3.[Hour] = p.DeliveryHour\nLEFT JOIN Dim.[Date] dd4 ON dd4.[Date] = p.ShipDate\nLEFT JOIN Dim.[Time] dt4 ON dt4.[Hour] = p.ShipHour\nLEFT JOIN Dim.Vendor ve ON ve.VendorID = p.VendorID AND p.TransactionDate >= ve.StartDate AND (ve.EndDate IS NULL OR p.TransactionDate <= ve.EndDate)\nLEFT JOIN Dim.Employee em ON em.EmployeeID = p.EmployeeID AND p.TransactionDate >= em.StartDate AND (em.EndDate IS NULL OR p.TransactionDate <= em.EndDate)\nLEFT JOIN Dim.Product pr ON pr.ProductID = p.ProductID AND p.TransactionDate >= pr.StartDate AND (pr.EndDate IS NULL OR p.TransactionDate <= pr.EndDate)\nLEFT JOIN Dim.Store st ON st.StoreID = p.StoreID\nWHERE NOT EXISTS (\n    SELECT 1 FROM Fact.PurchaseTransaction f WHERE f.TransactionID = p.TransactionID\n);\n--BATCH--\nIF OBJECT_ID(\'Fact.AbsentFact\') IS NULL\nCREATE TABLE Fact.AbsentFact (\n    Absent_FactSK BIGINT IDENTITY NOT NULL,\n    EmployeeSK BIGINT,\n    StoreSK BIGINT,\n    AbsentDateSK INT,\n    AbsentHour INT,\n    Absent_CategorySK BIGINT,\n    LoadDate DATETIME2(6)\n);\n--BATCH--\nINSERT INTO Fact.AbsentFact (EmployeeSK, StoreSK, AbsentDateSK, AbsentHour, Absent_CategorySK, LoadDate)\nSELECT\n    em.EmployeeSK, st.StoreSK, dd.DateKey,\n    CAST(a.AbsentHour AS INT), ac.Absent_CategorySK, SYSUTCDATETIME()\nFROM silver_lh.Hr.Absent_Fact a\nLEFT JOIN Dim.Employee em ON em.EmployeeID = CAST(a.EmployeeID AS INT) AND a.AbsentDate >= em.StartDate AND (em.EndDate IS NULL OR a.AbsentDate <= em.EndDate)\nLEFT JOIN Dim.Store st ON st.StoreID = CAST(a.StoreID AS INT)\nLEFT JOIN Dim.[Date] dd ON dd.[Date] = a.AbsentDate\nLEFT JOIN Dim.AbsentCategory ac ON ac.Absent_CategoryID = CAST(a.Absent_CategoryID AS INT)\nWHERE NOT EXISTS (\n    SELECT 1 FROM Fact.AbsentFact f WHERE f.EmployeeSK = em.EmployeeSK AND f.AbsentDateSK = dd.DateKey\n);\n--BATCH--\nIF OBJECT_ID(\'Fact.MisconductFact\') IS NULL\nCREATE TABLE Fact.MisconductFact (\n    Misconduct_FactSK BIGINT IDENTITY NOT NULL,\n    EmployeeSK BIGINT,\n    StoreSK BIGINT,\n    MisconductDateSK INT,\n    MisconductSK BIGINT,\n    DecisionSK BIGINT,\n    LoadDate DATETIME2(6)\n);\n--BATCH--\nINSERT INTO Fact.MisconductFact (EmployeeSK, StoreSK, MisconductDateSK, MisconductSK, DecisionSK, LoadDate)\nSELECT\n    em.EmployeeSK, st.StoreSK, dd.DateKey, mc.MisconductSK, de.DecisionSK, SYSUTCDATETIME()\nFROM silver_lh.Hr.Misconduct_Fact m\nLEFT JOIN Dim.Employee em ON em.EmployeeID = CAST(m.EmployeeID AS INT) AND m.MisconductDate >= em.StartDate AND (em.EndDate IS NULL OR m.MisconductDate <= em.EndDate)\nLEFT JOIN Dim.Store st ON st.StoreID = CAST(m.StoreID AS INT)\nLEFT JOIN Dim.[Date] dd ON dd.[Date] = m.MisconductDate\nLEFT JOIN Dim.Misconduct mc ON mc.MisconductID = CAST(m.MisconductID AS INT)\nLEFT JOIN Dim.Decision de ON de.DecisionID = CAST(m.DecisionID AS INT)\nWHERE NOT EXISTS (\n    SELECT 1 FROM Fact.MisconductFact f WHERE f.EmployeeSK = em.EmployeeSK AND f.MisconductDateSK = dd.DateKey\n);\n--BATCH--\nIF OBJECT_ID(\'Fact.OvertimeFact\') IS NULL\nCREATE TABLE Fact.OvertimeFact (\n    OvertimeSK BIGINT IDENTITY NOT NULL,\n    EmployeeSK BIGINT,\n    EmployeeName VARCHAR(250),\n    OverTimeDateSK INT,\n    Overtime_StartTimeSK INT,\n    Overtime_EndTimeSK INT,\n    LoadDate DATETIME2(6)\n);\n--BATCH--\nINSERT INTO Fact.OvertimeFact (EmployeeSK, EmployeeName, OverTimeDateSK, Overtime_StartTimeSK, Overtime_EndTimeSK, LoadDate)\nSELECT\n    em.EmployeeSK, o.EmployeeName, dd.DateKey, dt1.TimeKey, dt2.TimeKey, SYSUTCDATETIME()\nFROM silver_lh.Hr.Overtime_Fact o\nLEFT JOIN Dim.Employee em ON em.EmployeeNo = o.EmployeeNo AND o.OverTimeDate >= em.StartDate AND (em.EndDate IS NULL OR o.OverTimeDate <= em.EndDate)\nLEFT JOIN Dim.[Date] dd ON dd.[Date] = o.OverTimeDate\nLEFT JOIN Dim.[Time] dt1 ON dt1.[Hour] = o.Overtime_StartHour\nLEFT JOIN Dim.[Time] dt2 ON dt2.[Hour] = o.Overtime_EndHour\nWHERE NOT EXISTS (\n    SELECT 1 FROM Fact.OvertimeFact f WHERE f.EmployeeSK = em.EmployeeSK AND f.OverTimeDateSK = dd.DateKey\n);\n'




def main():
    conn = get_connection()

    run_batches(conn, SCHEMA_SQL, "Schemas")
    run_batches(conn, DIM_DATE_TIME_DDL_SQL, "Dim_Date_Time_DDL")

    cur = conn.cursor()
    cur.fast_executemany = True

    # Insert-missing-only, never truncate: Gold is never dropped/cleared, per the
    # standing rule. Once the full 2017-2027 date range and all 24 hours exist, this
    # is a no-op on every subsequent run.
    existing_date_keys = {row[0] for row in cur.execute("SELECT DateKey FROM Dim.[Date]").fetchall()}
    missing_date_rows = [r for r in build_dim_date_rows() if r[0] not in existing_date_keys]
    if missing_date_rows:
        cur.executemany(
            "INSERT INTO Dim.[Date] (DateKey, [Date], [Day], DayName, Weekday, WeekNumber, "
            "WeekendOrWeekday, MonthNumber, MonthName, [Quarter], [Year], LastAdjusted) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            missing_date_rows,
        )
    print(f"Dim.Date: {len(missing_date_rows)} new rows inserted ({len(existing_date_keys)} already existed).")

    existing_time_keys = {row[0] for row in cur.execute("SELECT TimeKey FROM Dim.[Time]").fetchall()}
    missing_time_rows = [r for r in build_dim_time_rows() if r[0] not in existing_time_keys]
    if missing_time_rows:
        cur.executemany(
            "INSERT INTO Dim.[Time] (TimeKey, [Hour], PeriodOfDay, LastAdjusted) VALUES (?, ?, ?, ?)",
            missing_time_rows,
        )
    print(f"Dim.Time: {len(missing_time_rows)} new rows inserted ({len(existing_time_keys)} already existed).")

    run_batches(conn, DIMENSIONS_SQL, "Dimensions")
    run_batches(conn, FACTS_SQL, "Facts")

    conn.close()
    print("Gold build complete.")


try:
    main()
except Exception as e:
    log_error_to_silver("main", -1, "", f"{type(e).__name__}: {e}")
    raise
