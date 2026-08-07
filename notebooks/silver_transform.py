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
# META           "id": "c57c1630-f351-49ed-8b11-cb15406913f0"
# META         },
# META         {
# META           "id": "d8258430-89ae-44fe-a59d-660300de60ed"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

"""
Bronze -> Silver transform for the Blu Fabric Medallion build.

Runs as a Fabric Notebook (PySpark). Reads every Bronze table/file from bronze_lh
and writes cleaned, joined, deduplicated Delta tables into silver_lh. This is the
ONE place all Silver transform logic lives (structured OLTP data and HR data both -
see CLAUDE.md for why Notebook-only was chosen over a Warehouse: a Lakehouse's SQL
analytics endpoint is read-only, so a Warehouse would be needed for any T-SQL-based
transform; going Notebook-only avoids that split entirely and keeps one engine).

Silver output is still at business-key grain (StoreID, EmployeeID, etc.) - no
surrogate keys, no SCD history yet. That's Gold's job (Phase 5): DimDate/DimTime,
surrogate keys, and SCD Type 2 history for Product/Vendor/POSChannel/Employee.MaritalStatus.

Every transform decision below is grounded in a fact actually checked against the
live OLTP schema or the raw HR files - see the inline notes for what was verified
and where (per project rule: confirm from source, don't assume from the drafted STTM).

Run this as a Fabric Notebook attached to any Lakehouse in the workspace (abfss
paths are explicit below, so attachment choice doesn't matter).

silver_lh is schema-enabled (created with creationPayload.enableSchemas=true - a
non-schema-enabled Lakehouse cannot be retrofitted, confirmed live). Tables land
under Tables/<Schema>/<name> - Retail for the 9 OLTP-sourced tables, Hr for the 6
HR-sourced tables, dbo for the cross-cutting DQ_Log - matching the already-reviewed
STTM's Retail/Hr staging-schema convention.
"""
import datetime
import struct

import pyodbc
import notebookutils
from pyspark.sql import functions as F
from pyspark.sql import Window

WORKSPACE_ID = "3b611871-73f7-4f53-9f86-ff01a7469f86"
BRONZE_LAKEHOUSE_ID = "c57c1630-f351-49ed-8b11-cb15406913f0"
SILVER_LAKEHOUSE_ID = "d8258430-89ae-44fe-a59d-660300de60ed"

BRONZE_TABLES = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{BRONZE_LAKEHOUSE_ID}/Tables"
BRONZE_FILES = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{BRONZE_LAKEHOUSE_ID}/Files/hr"
SILVER_TABLES = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{SILVER_LAKEHOUSE_ID}/Tables"

UNKNOWN_PROMOTION_ID = -1  # sentinel surrogate for unresolved PromotionID (Finding #11)

# ---------------------------------------------------------------------------
# Incremental fact load. Per user decision: dims always fully truncate+reload
# (no cross-check against Gold needed - see write_silver, unchanged), but FACT
# tables should only bring in yesterday's Bronze rows, or - to self-heal after a
# missed/failed run - any earlier row whose business key isn't reflected in Gold
# yet. Checking "already in Gold" requires querying gold_wh directly (same
# notebookutils.credentials.getToken + pyodbc pattern already proven working in
# notebooks/gold_transform.py - no separate JDBC mechanism needed).
# ---------------------------------------------------------------------------
GOLD_WH_SERVER = "f5lxhg36d4buvdqvhaz5wqlpbq-oemgco7xonju7h4g74a2oru7qy.datawarehouse.fabric.microsoft.com"
GOLD_WH_DATABASE = "gold_wh"
SQL_COPT_SS_ACCESS_TOKEN = 1256
YESTERDAY = datetime.datetime.now(datetime.timezone.utc).date() - datetime.timedelta(days=1)


def get_gold_connection():
    token = notebookutils.credentials.getToken("https://database.windows.net/")
    token_bytes = token.encode("utf-16-le")
    token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    conn_str = (
        f"DRIVER={{ODBC Driver 18 for SQL Server}};"
        f"SERVER={GOLD_WH_SERVER};DATABASE={GOLD_WH_DATABASE};Encrypt=yes"
    )
    return pyodbc.connect(conn_str, attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_struct}, autocommit=True)


def query_gold(sql_query):
    """Read-only query against gold_wh. Returns [] if it fails - expected on the very
    first-ever run, before the target Fact table exists in Gold at all."""
    try:
        conn = get_gold_connection()
        cur = conn.cursor()
        cur.execute(sql_query)
        rows = [tuple(r) for r in cur.fetchall()]
        conn.close()
        return rows
    except pyodbc.Error as e:
        print(f"[incremental] Gold query failed (expected if the Fact table doesn't exist yet): {e}")
        return []


def apply_incremental_filter(df, date_col, key_cols, gold_query):
    """Keep only rows with date_col <= yesterday that aren't already reflected in
    Gold (anti-joined on key_cols against gold_query's results). Rows dated exactly
    yesterday are naturally included - on a normal daily schedule they can never
    already be in Gold, so no separate "== yesterday" branch is needed; this single
    condition also self-heals any earlier gap left by a missed/failed run, since
    those rows likewise won't be in Gold yet."""
    candidate = df.filter(F.col(date_col) <= F.lit(YESTERDAY))
    existing_rows = query_gold(gold_query)
    if not existing_rows:
        print(f"[incremental] no existing Gold keys for this table - keeping all rows with {date_col} <= {YESTERDAY}.")
        return candidate
    existing_df = spark.createDataFrame(existing_rows, schema=key_cols)
    filtered = candidate.join(existing_df, on=key_cols, how="left_anti")
    print(f"[incremental] {len(existing_rows)} existing Gold keys found for this table.")
    return filtered


def read_bronze(table_name):
    return spark.read.format("delta").load(f"{BRONZE_TABLES}/{table_name}")


def write_silver(df, table_name, schema="dbo"):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{SILVER_TABLES}/{schema}/{table_name}")
    print(f"[{schema}.{table_name}] {df.count()} rows written to Silver.")


# ---------------------------------------------------------------------------
# Data-quality log. One generic Delta table (DQ_Log), modeled on the legacy
# Tesca_ProjControl.Control.Anomalies table but adapted: row-level entries for
# findings tied to a specific business key (Promotion FK remap, Store
# City/State mismatch), summary entries (with a RowCount, no RecordKey) for
# pure dedup/filter counts where "which exact row" isn't meaningful signal.
# Unlike every other Silver table (overwrite), this one APPENDS across runs so
# trends over time are visible via RunTimestamp.
# ---------------------------------------------------------------------------
DQ_LOG_COLUMNS = ["RunTimestamp", "SourceTable", "RuleName", "RecordKey", "RowCount", "Detail"]
_dq_log_frames = []


def log_row_level(affected_df, source_table, rule_name, key_col, detail_col):
    entry = (affected_df
             .select(F.col(key_col).cast("string").alias("RecordKey"), F.col(detail_col).alias("Detail"))
             .withColumn("RunTimestamp", F.current_timestamp())
             .withColumn("SourceTable", F.lit(source_table))
             .withColumn("RuleName", F.lit(rule_name))
             .withColumn("RowCount", F.lit(None).cast("long"))
             .select(*DQ_LOG_COLUMNS))
    _dq_log_frames.append(entry)


def log_summary(source_table, rule_name, row_count, detail):
    entry = (spark.createDataFrame([(source_table, rule_name, row_count, detail)],
                                    schema=["SourceTable", "RuleName", "RowCount", "Detail"])
              .withColumn("RunTimestamp", F.current_timestamp())
              .withColumn("RecordKey", F.lit(None).cast("string"))
              .select(*DQ_LOG_COLUMNS))
    _dq_log_frames.append(entry)


def write_dq_log():
    if not _dq_log_frames:
        print("[DQ_Log] no entries this run.")
        return
    combined = _dq_log_frames[0]
    for frame in _dq_log_frames[1:]:
        combined = combined.unionByName(frame)
    combined.write.format("delta").mode("append").option("mergeSchema", "true").save(f"{SILVER_TABLES}/dbo/DQ_Log")
    print(f"[DQ_Log] {combined.count()} entries appended.")


# ---------------------------------------------------------------------------
# Structured (OLTP-sourced) tables - joins confirmed live against Tesca_ProjOLTP's
# actual schema (INFORMATION_SCHEMA.TABLES query), not assumed from the STTM.
# ---------------------------------------------------------------------------

def build_store():
    # Store carries its OWN StateID column in addition to CityID - confirmed live
    # that these disagree for 86 of 830 rows (e.g. StoreID 18: Store.StateID=103,
    # but its CityID=19 maps to StateID=166 via City). Per user decision: the join
    # chain (Store.CityID -> City.StateID -> State) is authoritative, matching the
    # originally reviewed STTM logic - Store's own raw StateID is dropped/ignored.
    # The 86-row mismatch is logged as a data-quality finding, not silently resolved.
    store_raw = read_bronze("Store")
    city = read_bronze("City").select("CityID", "CityName", "StateID")
    state = read_bronze("State").select("StateID", "State")

    mismatch = (store_raw
                .join(city.withColumnRenamed("StateID", "City_StateID"), "CityID", "left")
                .filter(F.col("StateID") != F.col("City_StateID"))
                .withColumn("Detail", F.concat(
                    F.lit("Store.StateID="), F.col("StateID").cast("string"),
                    F.lit(" vs City-derived StateID="), F.col("City_StateID").cast("string"),
                    F.lit(" - City-derived value used"))))
    log_row_level(mismatch, "Store", "Store_StateID_Mismatch", "StoreID", "Detail")

    store = store_raw.drop("StateID")
    df = (store
          .join(city, "CityID", "left")
          .join(state, "StateID", "left")
          .select("StoreID", "StoreName", "StreetAddress", "CityName", "State"))
    write_silver(df, "Store", schema="Retail")


def build_product():
    product = read_bronze("Product")
    dept = read_bronze("Department")
    df = (product
          .join(dept, "DepartmentID", "left")
          .select("ProductID", "Product", "ProductNumber", "UnitPrice", "Department"))
    write_silver(df, "Product", schema="Retail")


def build_promotion():
    promo = read_bronze("Promotion")
    ptype = read_bronze("PromotionType")
    df = (promo
          .join(ptype, "PromotionTypeID", "left")
          .select("PromotionID", "StartDate", "EndDate", "Promotion", "DiscountPercent"))
    # Add the unknown-member row so SalesTransaction rows with an unresolved
    # PromotionID (Finding #11 - 2.96M anomalies logged in the legacy Control.Anomalies
    # table, 100% PackageID 27 / AttributeName='Promotion') have somewhere valid to point.
    unknown_row = spark.createDataFrame(
        [(UNKNOWN_PROMOTION_ID, None, None, "No Promotion / Unresolved", None)],
        schema=df.schema,
    )
    write_silver(df.unionByName(unknown_row), "Promotion", schema="Retail")


def build_poschannel():
    df = read_bronze("POSChannel").select(
        "ChannelID", "ChannelNo", "DeviceModel", "SerialNo", "InstallationDate"
    )
    write_silver(df, "POSChannel", schema="Retail")


def build_customer():
    customer = read_bronze("Customer")
    city = read_bronze("City")
    state = read_bronze("State")
    df = (customer
          .join(city, "CityID", "left")
          .join(state, "StateID", "left")
          .withColumn("FullName", F.concat_ws(", ", F.upper("FirstName"), "LastName"))
          .select("CustomerID", "FullName", "CustomerAddress", "CityName", "State"))
    write_silver(df, "Customer", schema="Retail")


def build_vendor():
    vendor = read_bronze("Vendor")
    city = read_bronze("City")
    state = read_bronze("State")
    df = (vendor
          .join(city, "CityID", "left")
          .join(state, "StateID", "left")
          .withColumn("VendorName", F.concat_ws(", ", F.upper("FirstName"), "LastName"))
          .select("VendorID", "VendorNo", "VendorName", "RegistrationNo",
                  "VendorAddress", "CityName", "State"))
    write_silver(df, "Vendor", schema="Retail")


def build_employee():
    # Employee.MaritalStatus (the FK int) and MaritalStatus.MaritalStatus (the lookup
    # text) share the same column name - renaming the lookup's columns before the
    # join avoids relying on post-join DataFrame-reference disambiguation.
    employee = read_bronze("Employee")
    marital = (read_bronze("MaritalStatus")
               .select(F.col("MaritalStatusID"), F.col("MaritalStatus").alias("MaritalStatusName")))
    df = (employee
          .join(marital, employee["MaritalStatus"] == marital["MaritalStatusID"], "left")
          .withColumn("EmployeeName", F.concat_ws(", ", F.upper("FirstName"), "LastName"))
          .select("EmployeeID", "EmployeeNo", "EmployeeName", F.col("DoB").alias("DOB"),
                  F.col("MaritalStatusName").alias("MaritalStatus")))
    write_silver(df, "Employee", schema="Retail")


def build_sales_transaction():
    df = read_bronze("SalesTransaction")
    valid_promo_ids = [r.PromotionID for r in read_bronze("Promotion").select("PromotionID").collect()]
    # Coalesce to False so a NULL PromotionID is explicitly treated as "not valid"
    # (isin() alone returns NULL for a NULL input, which .filter() would silently
    # drop rather than flag) - same condition drives both the log and the remap.
    is_valid_promo = F.coalesce(F.col("PromotionID").isin(valid_promo_ids), F.lit(False))

    unresolved = (df.filter(~is_valid_promo)
                    .withColumn("Detail", F.concat(
                        F.lit("PromotionID "), F.coalesce(F.col("PromotionID").cast("string"), F.lit("NULL")),
                        F.lit(" not found in Promotion dimension - remapped to -1"))))
    log_row_level(unresolved, "SalesTransaction", "PromotionFK_UnknownMember", "TransactionID", "Detail")

    df = (df
          .withColumn("TransactionDate", F.to_date("TransDate"))
          .withColumn("TransactionHour", F.hour("TransDate"))
          .withColumn("OrderDate", F.to_date("OrderDate"))
          .withColumn("OrderHour", F.hour("OrderDate"))
          .withColumn("DeliveryDate", F.to_date("DeliveryDate"))
          .withColumn("DeliveryHour", F.hour("DeliveryDate"))
          .withColumn("PromotionID",
                      F.when(is_valid_promo, F.col("PromotionID"))
                       .otherwise(F.lit(UNKNOWN_PROMOTION_ID)))
          .select("TransactionID", "TransactionNO", "TransactionDate", "TransactionHour",
                  "OrderDate", "OrderHour", "DeliveryDate", "DeliveryHour",
                  "ChannelID", "CustomerID", "EmployeeID", "ProductID", "StoreID",
                  "PromotionID", "Quantity", "TaxAmount", "LineAmount", "LineDiscountAmount"))
    df = apply_incremental_filter(df, "TransactionDate", ["TransactionID"],
                                   "SELECT DISTINCT TransactionID FROM Fact.SalesTransaction")
    write_silver(df, "SalesTransaction", schema="Retail")


def build_purchase_transaction():
    df = read_bronze("PurchaseTransaction")
    df = (df
          .withColumn("TransactionDate", F.to_date("TransDate"))
          .withColumn("TransactionHour", F.hour("TransDate"))
          .withColumn("OrderDate", F.to_date("OrderDate"))
          .withColumn("OrderHour", F.hour("OrderDate"))
          .withColumn("DeliveryDate", F.to_date("DeliveryDate"))
          .withColumn("DeliveryHour", F.hour("DeliveryDate"))
          .withColumn("ShipDate", F.to_date("ShipDate"))
          .withColumn("ShipHour", F.hour("ShipDate"))
          .select("TransactionID", "TransactionNO", "TransactionDate", "TransactionHour",
                  "OrderDate", "OrderHour", "DeliveryDate", "DeliveryHour",
                  "ShipDate", "ShipHour", "VendorID", "EmployeeID", "ProductID",
                  "StoreID", "Quantity", "TaxAmount", "LineAmount"))
    df = apply_incremental_filter(df, "TransactionDate", ["TransactionID"],
                                   "SELECT DISTINCT TransactionID FROM Fact.PurchaseTransaction")
    write_silver(df, "PurchaseTransaction", schema="Retail")


# ---------------------------------------------------------------------------
# HR-sourced tables. Cleaning rules below are grounded in a direct check of the
# raw CSVs (see chat/CLAUDE.md), not just the drafted STTM's say-so:
#   - absent_data.csv: 1,048,575 rows, 143,292 duplicate (empid, absent_date) combos
#   - misconduct_trans.csv: 48,576 fully-blank rows (~4.6%), 131,418 duplicate
#     (empid, misconduct_date) combos among the non-blank rows
#   - hr_misconduct.csv: 5 exact duplicate rows out of 10
#   - OvertimeData.csv: latin1-encoded (not utf-8), mixed '/' and '-' date
#     separators (both DD-first), 3 exact duplicate (EmployeeNo, StartOvertime) rows
# ---------------------------------------------------------------------------

def build_absent_category():
    df = spark.read.option("header", True).csv(f"{BRONZE_FILES}/absent_category.csv")
    write_silver(df, "Absent_Category", schema="Hr")


def build_decision():
    df = spark.read.option("header", True).csv(f"{BRONZE_FILES}/hr_misconduct_decision.csv")
    write_silver(df, "Decision", schema="Hr")


def build_misconduct_lookup():
    df = spark.read.option("header", True).csv(f"{BRONZE_FILES}/hr_misconduct.csv")
    before = df.count()
    df = df.dropDuplicates()  # 5 exact duplicate rows confirmed in the raw file
    after = df.count()
    log_summary("Misconduct", "Misconduct_Lookup_Dedup", before - after,
                f"Dropped {before - after} exact duplicate rows ({before} -> {after})")
    write_silver(df, "Misconduct", schema="Hr")


def build_absent_fact():
    df = spark.read.option("header", True).csv(f"{BRONZE_FILES}/absent_data.csv")
    before = df.count()
    # absent_data.csv has the same mixed '/' / '-' separator problem as OvertimeData.csv
    # (275 raw rows use '17/06/2026' instead of 'dd-MM-yyyy') - found by checking why
    # Absent_Fact had null AbsentDate rows after the original single-format parse, not
    # assumed clean just because OvertimeData.csv was the only file checked for this.
    df = df.withColumn("absent_date_norm", F.regexp_replace("absent_date", "/", "-"))
    df = df.withColumn("absent_date", F.to_date("absent_date_norm", "dd-MM-yyyy")).drop("absent_date_norm")
    # STTM draft keeps MIN(Absent_factID) per (EmployeeID, AbsentDate) - Absent_factID
    # was just a load-order IDENTITY column with no business meaning, so this is
    # equivalent to "keep the first-seen row per employee/date" - replicated here
    # with a row_number() over the file's natural order as the IDENTITY proxy.
    w = Window.partitionBy("empid", "absent_date").orderBy(F.monotonically_increasing_id())
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    after = df.count()
    log_summary("Absent_Fact", "Absent_Dedup", before - after,
                f"Dropped {before - after} duplicate (empid, absent_date) rows ({before} -> {after})")
    df = df.select(
        F.col("empid").cast("int").alias("EmployeeID"),
        F.col("store").alias("StoreID"),
        F.col("absent_date").alias("AbsentDate"),
        F.col("absent_hour").alias("AbsentHour"),
        F.col("absent_category").alias("Absent_CategoryID"),
    )
    # Gold's Fact.AbsentFact only stores surrogate FKs (EmployeeSK, AbsentDateSK), no
    # raw business values - reconstruct (EmployeeID, AbsentDate) via a join back
    # through Dim.Employee/Dim.[Date] so it's comparable to Silver's own columns.
    df = apply_incremental_filter(df, "AbsentDate", ["EmployeeID", "AbsentDate"], """
        SELECT DISTINCT em.EmployeeID, dd.[Date]
        FROM Fact.AbsentFact f
        JOIN Dim.Employee em ON em.EmployeeSK = f.EmployeeSK
        JOIN Dim.[Date] dd ON dd.DateKey = f.AbsentDateSK
    """)
    write_silver(df, "Absent_Fact", schema="Hr")


def build_misconduct_fact():
    df = spark.read.option("header", True).csv(f"{BRONZE_FILES}/misconduct_trans.csv")
    before_raw = df.count()
    df = df.filter(F.col("empid").isNotNull())  # drops the 48,576 fully-blank rows
    after_blank_filter = df.count()
    log_summary("Misconduct_Fact", "Misconduct_BlankRowFilter", before_raw - after_blank_filter,
                f"Dropped {before_raw - after_blank_filter} fully-blank rows ({before_raw} -> {after_blank_filter})")

    df = df.withColumn("misconduct_date", F.to_date("misconduct_date", "dd-MM-yyyy"))
    # STTM draft keeps MAX(Misconduct_FactID) per (EmployeeID, MisconductDate) - same
    # load-order-IDENTITY reasoning as Absent_Fact, but keeping the LAST-seen row.
    w = Window.partitionBy("empid", "misconduct_date").orderBy(F.monotonically_increasing_id().desc())
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    after_dedup = df.count()
    log_summary("Misconduct_Fact", "Misconduct_Dedup", after_blank_filter - after_dedup,
                f"Dropped {after_blank_filter - after_dedup} duplicate (empid, misconduct_date) rows "
                f"({after_blank_filter} -> {after_dedup})")
    df = df.select(
        F.col("empid").cast("int").alias("EmployeeID"),
        F.col("storeid").alias("StoreID"),
        F.col("misconduct_date").alias("MisconductDate"),
        F.col("misconduct_id").alias("MisconductID"),
        F.col("decision_id").alias("DecisionID"),
    )
    # Same reconstruction-via-join reasoning as Absent_Fact above.
    df = apply_incremental_filter(df, "MisconductDate", ["EmployeeID", "MisconductDate"], """
        SELECT DISTINCT em.EmployeeID, dd.[Date]
        FROM Fact.MisconductFact f
        JOIN Dim.Employee em ON em.EmployeeSK = f.EmployeeSK
        JOIN Dim.[Date] dd ON dd.DateKey = f.MisconductDateSK
    """)
    write_silver(df, "Misconduct_Fact", schema="Hr")


def build_overtime_fact():
    df = spark.read.option("header", True).option("encoding", "ISO-8859-1").csv(f"{BRONZE_FILES}/OvertimeData.csv")
    before = df.count()
    # Normalize the mixed '/' / '-' separators (both DD-first) to one format before parsing.
    for col in ["StartOvertime", "EndOvertime"]:
        df = df.withColumn(f"{col}_norm", F.regexp_replace(col, "-", "/"))
        df = df.withColumn(f"{col}_ts", F.to_timestamp(f"{col}_norm", "dd/MM/yyyy H:mm"))
    df = df.withColumn("EmployeeName", F.concat_ws(", ", F.upper("FirstName"), "LastName"))
    df = df.withColumn("OverTimeDate", F.to_date("StartOvertime_ts"))
    # STTM draft keeps the earliest StartOverTime per (EmployeeNo, OverTimeDate).
    w = Window.partitionBy("EmployeeNo", "OverTimeDate").orderBy("StartOvertime_ts")
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    after = df.count()
    log_summary("Overtime_Fact", "Overtime_Dedup", before - after,
                f"Dropped {before - after} duplicate (EmployeeNo, OverTimeDate) rows ({before} -> {after})")
    df = df.select(
        "EmployeeNo", "EmployeeName", "OverTimeDate",
        F.hour("StartOvertime_ts").alias("Overtime_StartHour"),
        F.hour("EndOvertime_ts").alias("Overtime_EndHour"),
    )
    # Overtime's Employee join key is EmployeeNo (string), not EmployeeID - matches
    # 03_facts.sql's own join (Dim.Employee ON EmployeeNo = o.EmployeeNo), no cast needed.
    df = apply_incremental_filter(df, "OverTimeDate", ["EmployeeNo", "OverTimeDate"], """
        SELECT DISTINCT em.EmployeeNo, dd.[Date]
        FROM Fact.OvertimeFact f
        JOIN Dim.Employee em ON em.EmployeeSK = f.EmployeeSK
        JOIN Dim.[Date] dd ON dd.DateKey = f.OverTimeDateSK
    """)
    write_silver(df, "Overtime_Fact", schema="Hr")


def main():
    build_store()
    build_product()
    build_promotion()
    build_poschannel()
    build_customer()
    build_vendor()
    build_employee()
    build_sales_transaction()
    build_purchase_transaction()
    build_absent_category()
    build_decision()
    build_misconduct_lookup()
    build_absent_fact()
    build_misconduct_fact()
    build_overtime_fact()
    write_dq_log()
    print("Silver build complete.")


main()
