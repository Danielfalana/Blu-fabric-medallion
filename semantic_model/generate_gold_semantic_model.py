"""Generates the full TMDL definition for the Blu Gold semantic model
(Direct Lake over gold_wh). Codegen only - no data movement, no Fabric connection.
Writes files under OUT_DIR for the deploy script to base64-encode and submit."""
import pathlib
import uuid

OUT_DIR = pathlib.Path(r"C:\Users\moyin\OneDrive\Documents\M Fabric Project\semantic_model\Blu Gold Semantic Model\definition")
WORKSPACE_ID = "3b611871-73f7-4f53-9f86-ff01a7469f86"
GOLD_WH_ID = "2e3e21f6-5f1a-402f-af18-cc67b8945f10"

def lt():
    return str(uuid.uuid4())

def col(name, source, dtype, hidden=False, summarize="none", fmt=None):
    lines = [f"\tcolumn {q(name)}"]
    lines.append(f"\t\tdataType: {dtype}")
    if hidden:
        lines.append("\t\tisHidden")
    lines.append(f"\t\tsourceColumn: {source}")
    lines.append(f"\t\tsummarizeBy: {summarize}")
    if fmt:
        lines.append(f"\t\tformatString: {fmt}")
    lines.append(f"\t\tlineageTag: {lt()}")
    return "\n".join(lines)

def q(name):
    if any(c in name for c in " .-'"):
        return "'" + name.replace("'", "''") + "'"
    return name

def measure(name, expr, fmt="#,##0"):
    return f"\tmeasure {q(name)} = {expr}\n\t\tformatString: {fmt}\n\t\tlineageTag: {lt()}"

def table_tmdl(name, columns_tmdl, measures_tmdl, entity_name, schema_name):
    parts = [f"table {q(name)}", f"\tlineageTag: {lt()}", ""]
    if measures_tmdl:
        parts.append("\n\n".join(measures_tmdl))
        parts.append("")
    parts.append("\n\n".join(columns_tmdl))
    parts.append("")
    parts.append(f"\tpartition {q(name)} = entity")
    parts.append("\t\tmode: directLake")
    parts.append("\t\tsource")
    parts.append(f"\t\t\tentityName: {entity_name}")
    parts.append(f"\t\t\tschemaName: {schema_name}")
    parts.append("\t\t\texpressionSource: DirectLakeSource")
    return "\n".join(parts)


tables = {}

# ============================== DIM TABLES ==============================

tables["Store"] = table_tmdl("Store", [
    col("StoreSK", "StoreSK", "int64", hidden=True),
    col("StoreID", "StoreID", "int64", hidden=True),
    col("Store Name", "StoreName", "string"),
    col("Street Address", "StreetAddress", "string"),
    col("City", "CityName", "string"),
    col("State", "State", "string"),
], [], "Store", "Dim")

tables["Product"] = table_tmdl("Product", [
    col("ProductSK", "ProductSK", "int64", hidden=True),
    col("ProductID", "ProductID", "int64", hidden=True),
    col("Product", "Product", "string"),
    col("Product Number", "ProductNumber", "string"),
    col("Unit Price", "UnitPrice", "double", fmt="$#,##0.00"),
    col("Department", "Department", "string"),
    col("Version Start Date", "StartDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Version End Date", "EndDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Is Current Version", "Active", "boolean"),
], [], "Product", "Dim")

tables["Promotion"] = table_tmdl("Promotion", [
    col("PromotionSK", "PromotionSK", "int64", hidden=True),
    col("PromotionID", "PromotionID", "int64", hidden=True),
    col("Promotion", "Promotion", "string"),
    col("Promo Start Date", "PromoStartDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Promo End Date", "PromoEndDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Discount Percent", "DiscountPercent", "double", fmt="0.00%"),
], [], "Promotion", "Dim")

tables["POSChannel"] = table_tmdl("POS Channel", [
    col("ChannelSK", "ChannelSK", "int64", hidden=True),
    col("ChannelID", "ChannelID", "int64", hidden=True),
    col("Channel No", "ChannelNo", "string"),
    col("Device Model", "DeviceModel", "string"),
    col("Serial No", "SerialNo", "string"),
    col("Installation Date", "InstallationDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Version Start Date", "StartDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Version End Date", "EndDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Is Current Version", "Active", "boolean"),
], [
    measure("Total Device Versions", "COUNTROWS('POS Channel')"),
    measure("Distinct Channels", "DISTINCTCOUNT('POS Channel'[ChannelID])"),
    measure("Device Replacements", "[Total Device Versions] - [Distinct Channels]"),
], "POSChannel", "Dim")

tables["Customer"] = table_tmdl("Customer", [
    col("CustomerSK", "CustomerSK", "int64", hidden=True),
    col("CustomerID", "CustomerID", "int64", hidden=True),
    col("Full Name", "FullName", "string"),
    col("Customer Address", "CustomerAddress", "string"),
    col("City", "CityName", "string"),
    col("State", "State", "string"),
], [], "Customer", "Dim")

tables["Vendor"] = table_tmdl("Vendor", [
    col("VendorSK", "VendorSK", "int64", hidden=True),
    col("VendorID", "VendorID", "int64", hidden=True),
    col("Vendor No", "VendorNo", "int64", hidden=True),
    col("Vendor Name", "VendorName", "string"),
    col("Registration No", "RegistrationNo", "string"),
    col("Vendor Address", "VendorAddress", "string"),
    col("City", "CityName", "string"),
    col("State", "State", "string"),
    col("Version Start Date", "StartDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Version End Date", "EndDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Is Current Version", "Active", "boolean"),
], [
    measure("Total Vendor Versions", "COUNTROWS(Vendor)"),
    measure("Distinct Vendors", "DISTINCTCOUNT(Vendor[VendorID])"),
    measure("Vendor Info Changes", "[Total Vendor Versions] - [Distinct Vendors]"),
], "Vendor", "Dim")

tables["Employee"] = table_tmdl("Employee", [
    col("EmployeeSK", "EmployeeSK", "int64", hidden=True),
    col("EmployeeID", "EmployeeID", "int64", hidden=True),
    col("Employee No", "EmployeeNo", "string"),
    col("Employee Name", "EmployeeName", "string"),
    col("Date of Birth", "DOB", "dateTime", fmt="yyyy-MM-dd"),
    col("Marital Status", "MaritalStatus", "string"),
    col("Version Start Date", "StartDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Version End Date", "EndDate", "dateTime", fmt="yyyy-MM-dd"),
    col("Is Current Version", "Active", "boolean"),
], [
    measure("Total Employee Versions", "COUNTROWS(Employee)"),
    measure("Distinct Employees", "DISTINCTCOUNT(Employee[EmployeeID])"),
    measure("Employee Attribute Changes", "[Total Employee Versions] - [Distinct Employees]"),
], "Employee", "Dim")

tables["AbsentCategory"] = table_tmdl("Absent Category", [
    col("Absent_CategorySK", "Absent_CategorySK", "int64", hidden=True),
    col("Absent_CategoryID", "Absent_CategoryID", "int64", hidden=True),
    col("Absent Category", "Absent_Category", "string"),
], [], "AbsentCategory", "Dim")

tables["Decision"] = table_tmdl("Decision", [
    col("DecisionSK", "DecisionSK", "int64", hidden=True),
    col("DecisionID", "DecisionID", "int64", hidden=True),
    col("Decision", "Decision", "string"),
], [], "Decision", "Dim")

tables["Misconduct"] = table_tmdl("Misconduct", [
    col("MisconductSK", "MisconductSK", "int64", hidden=True),
    col("MisconductID", "MisconductID", "int64", hidden=True),
    col("Misconduct Description", "MisconductDesc", "string"),
], [], "Misconduct", "Dim")

date_cols = [
    col("DateKey", "DateKey", "int64", hidden=True),
    col("Date", "Date", "dateTime", fmt="yyyy-MM-dd"),
    col("Day", "Day", "int64", hidden=True),
    col("Day Name", "DayName", "string"),
    col("Weekday", "Weekday", "int64", hidden=True),
    col("Week Number", "WeekNumber", "int64"),
    col("Weekend Or Weekday", "WeekendOrWeekday", "string"),
    col("Month Number", "MonthNumber", "int64", hidden=True),
    col("Month Name", "MonthName", "string"),
    col("Quarter", "Quarter", "string"),
    col("Year", "Year", "int64"),
]
tables["Date"] = (
    f"table Date\n\tlineageTag: {lt()}\n\tdataCategory: Time\n\n"
    + "\n\n".join(date_cols)
    + f"\n\n\tpartition Date = entity\n\t\tmode: directLake\n\t\tsource\n\t\t\tentityName: Date\n\t\t\tschemaName: Dim\n\t\t\texpressionSource: DirectLakeSource\n"
)

tables["Time"] = table_tmdl("Time", [
    col("TimeKey", "TimeKey", "int64", hidden=True),
    col("Hour", "Hour", "int64"),
    col("Period Of Day", "PeriodOfDay", "string"),
], [], "Time", "Dim")

# ============================== FACT TABLES ==============================

tables["SalesTransaction"] = table_tmdl("Sales Transaction", [
    col("TransactionID", "TransactionID", "int64", hidden=True),
    col("TransactionNO", "TransactionNO", "string", hidden=True),
    col("TransactionDateSK", "TransactionDateSK", "int64", hidden=True),
    col("TransactionHourSK", "TransactionHourSK", "int64", hidden=True),
    col("OrderDateSK", "OrderDateSK", "int64", hidden=True),
    col("OrderHourSK", "OrderHourSK", "int64", hidden=True),
    col("DeliveryDateSK", "DeliveryDateSK", "int64", hidden=True),
    col("DeliveryHourSK", "DeliveryHourSK", "int64", hidden=True),
    col("ChannelSK", "ChannelSK", "int64", hidden=True),
    col("CustomerSK", "CustomerSK", "int64", hidden=True),
    col("EmployeeSK", "EmployeeSK", "int64", hidden=True),
    col("ProductSK", "ProductSK", "int64", hidden=True),
    col("StoreSK", "StoreSK", "int64", hidden=True),
    col("PromotionSK", "PromotionSK", "int64", hidden=True),
    col("Quantity", "Quantity", "int64"),
    col("Tax Amount", "TaxAmount", "double", fmt="$#,##0.00"),
    col("Line Amount", "LineAmount", "double", fmt="$#,##0.00"),
    col("Line Discount Amount", "LineDiscountAmount", "double", fmt="$#,##0.00"),
], [
    measure("Total Sales Quantity", "SUM('Sales Transaction'[Quantity])"),
    measure("Total Sales Revenue", "SUM('Sales Transaction'[Line Amount])", fmt="$#,##0.00"),
    measure("Total Sales Tax", "SUM('Sales Transaction'[Tax Amount])", fmt="$#,##0.00"),
    measure("Total Sales Discount", "SUM('Sales Transaction'[Line Discount Amount])", fmt="$#,##0.00"),
    measure("Sales Transaction Count", "DISTINCTCOUNT('Sales Transaction'[TransactionID])"),
    measure("Sales With Promotion", "CALCULATE([Total Sales Revenue], 'Sales Transaction'[PromotionSK] <> -1)", fmt="$#,##0.00"),
    measure("Avg Products Per Basket", "AVERAGEX(VALUES('Sales Transaction'[TransactionID]), CALCULATE(DISTINCTCOUNT('Sales Transaction'[ProductSK])))", fmt="0.00"),
    measure("Total Revenue", "[Total Sales Revenue]", fmt="$#,##0.00"),
    measure("Marginal Revenue", "[Total Sales Revenue] - [Total Sales Discount] - [Total Sales Tax]", fmt="$#,##0.00"),
    measure("Gross Profit", "[Marginal Revenue] - [Marginal Production Cost]", fmt="$#,##0.00"),
    measure("Profit Margin %", "DIVIDE([Gross Profit], [Marginal Revenue])", fmt="0.00%"),
    measure("Revenue YoY", "[Total Sales Revenue] - CALCULATE([Total Sales Revenue], SAMEPERIODLASTYEAR('Date'[Date]))", fmt="$#,##0.00"),
    measure("Revenue QoQ", "[Total Sales Revenue] - CALCULATE([Total Sales Revenue], DATEADD('Date'[Date], -1, QUARTER))", fmt="$#,##0.00"),
    measure("Revenue MoM", "[Total Sales Revenue] - CALCULATE([Total Sales Revenue], DATEADD('Date'[Date], -1, MONTH))", fmt="$#,##0.00"),
], "SalesTransaction", "Fact")

tables["PurchaseTransaction"] = table_tmdl("Purchase Transaction", [
    col("TransactionID", "TransactionID", "int64", hidden=True),
    col("TransactionNO", "TransactionNO", "string", hidden=True),
    col("TransactionDateSK", "TransactionDateSK", "int64", hidden=True),
    col("TransactionHourSK", "TransactionHourSK", "int64", hidden=True),
    col("OrderDateSK", "OrderDateSK", "int64", hidden=True),
    col("OrderHourSK", "OrderHourSK", "int64", hidden=True),
    col("DeliveryDateSK", "DeliveryDateSK", "int64", hidden=True),
    col("DeliveryHourSK", "DeliveryHourSK", "int64", hidden=True),
    col("ShipDateSK", "ShipDateSK", "int64", hidden=True),
    col("ShipHourSK", "ShipHourSK", "int64", hidden=True),
    col("VendorSK", "VendorSK", "int64", hidden=True),
    col("EmployeeSK", "EmployeeSK", "int64", hidden=True),
    col("ProductSK", "ProductSK", "int64", hidden=True),
    col("StoreSK", "StoreSK", "int64", hidden=True),
    col("Quantity", "Quantity", "int64"),
    col("Tax Amount", "TaxAmount", "double", fmt="$#,##0.00"),
    col("Line Amount", "LineAmount", "double", fmt="$#,##0.00"),
], [
    measure("Total Purchase Quantity", "SUM('Purchase Transaction'[Quantity])"),
    measure("Total Purchase Cost", "SUM('Purchase Transaction'[Line Amount])", fmt="$#,##0.00"),
    measure("Total Purchase Tax", "SUM('Purchase Transaction'[Tax Amount])", fmt="$#,##0.00"),
    measure("Purchase Transaction Count", "DISTINCTCOUNT('Purchase Transaction'[TransactionID])"),
    measure(
        "Avg Delivery Days",
        "AVERAGEX('Purchase Transaction', "
        "VAR OrderDt = LOOKUPVALUE('Date'[Date], 'Date'[DateKey], 'Purchase Transaction'[OrderDateSK]) "
        "VAR DeliveryDt = LOOKUPVALUE('Date'[Date], 'Date'[DateKey], 'Purchase Transaction'[DeliveryDateSK]) "
        "RETURN DATEDIFF(OrderDt, DeliveryDt, DAY))",
        fmt="0.00",
    ),
    measure("Total Production Cost", "[Total Purchase Cost]", fmt="$#,##0.00"),
    measure("Marginal Production Cost", "[Total Purchase Cost] + [Total Purchase Tax]", fmt="$#,##0.00"),
    measure("Cost YoY", "[Total Purchase Cost] - CALCULATE([Total Purchase Cost], SAMEPERIODLASTYEAR('Date'[Date]))", fmt="$#,##0.00"),
    measure("Cost QoQ", "[Total Purchase Cost] - CALCULATE([Total Purchase Cost], DATEADD('Date'[Date], -1, QUARTER))", fmt="$#,##0.00"),
    measure("Cost MoM", "[Total Purchase Cost] - CALCULATE([Total Purchase Cost], DATEADD('Date'[Date], -1, MONTH))", fmt="$#,##0.00"),
], "PurchaseTransaction", "Fact")

tables["AbsentFact"] = table_tmdl("Absent Fact", [
    col("EmployeeSK", "EmployeeSK", "int64", hidden=True),
    col("StoreSK", "StoreSK", "int64", hidden=True),
    col("AbsentDateSK", "AbsentDateSK", "int64", hidden=True),
    col("Absent_CategorySK", "Absent_CategorySK", "int64", hidden=True),
    col("Absent Hour", "AbsentHour", "int64"),
], [
    measure("Absence Count", "COUNTROWS('Absent Fact')"),
], "AbsentFact", "Fact")

tables["MisconductFact"] = table_tmdl("Misconduct Fact", [
    col("EmployeeSK", "EmployeeSK", "int64", hidden=True),
    col("StoreSK", "StoreSK", "int64", hidden=True),
    col("MisconductDateSK", "MisconductDateSK", "int64", hidden=True),
    col("MisconductSK", "MisconductSK", "int64", hidden=True),
    col("DecisionSK", "DecisionSK", "int64", hidden=True),
], [
    measure("Misconduct Count", "COUNTROWS('Misconduct Fact')"),
], "MisconductFact", "Fact")

tables["OvertimeFact"] = table_tmdl("Overtime Fact", [
    col("EmployeeSK", "EmployeeSK", "int64", hidden=True),
    col("EmployeeName", "EmployeeName", "string", hidden=True),
    col("OverTimeDateSK", "OverTimeDateSK", "int64", hidden=True),
    col("Overtime_StartTimeSK", "Overtime_StartTimeSK", "int64", hidden=True),
    col("Overtime_EndTimeSK", "Overtime_EndTimeSK", "int64", hidden=True),
], [
    measure("Total Overtime Records", "COUNTROWS('Overtime Fact')"),
    measure(
        "Total Overtime Hours",
        "SUMX('Overtime Fact', "
        "VAR StartH = LOOKUPVALUE('Time'[Hour], 'Time'[TimeKey], 'Overtime Fact'[Overtime_StartTimeSK]) "
        "VAR EndH = LOOKUPVALUE('Time'[Hour], 'Time'[TimeKey], 'Overtime Fact'[Overtime_EndTimeSK]) "
        "RETURN EndH - StartH)",
        fmt="0.0",
    ),
], "OvertimeFact", "Fact")

# ============================== WRITE TABLE FILES ==============================
(OUT_DIR / "tables").mkdir(parents=True, exist_ok=True)
table_file_map = {
    "Store": "Store", "Product": "Product", "Promotion": "Promotion", "POSChannel": "POS Channel",
    "Customer": "Customer", "Vendor": "Vendor", "Employee": "Employee", "AbsentCategory": "Absent Category",
    "Decision": "Decision", "Misconduct": "Misconduct", "Date": "Date", "Time": "Time",
    "SalesTransaction": "Sales Transaction", "PurchaseTransaction": "Purchase Transaction",
    "AbsentFact": "Absent Fact", "MisconductFact": "Misconduct Fact", "OvertimeFact": "Overtime Fact",
}
for key, content in tables.items():
    fname = table_file_map[key].replace(" ", "") + ".tmdl"
    (OUT_DIR / "tables" / fname).write_text(content, encoding="utf-8")

print("Table files written:", len(tables))
for k in tables:
    print(" -", table_file_map[k])
