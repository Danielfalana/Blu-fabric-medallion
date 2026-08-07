"""Generates relationships.tmdl, model.tmdl, database.tmdl, expressions.tmdl,
definition.pbism for the Blu Gold semantic model. Codegen only."""
import pathlib
import uuid

OUT_DIR = pathlib.Path(r"C:\Users\moyin\OneDrive\Documents\M Fabric Project\semantic_model\Blu Gold Semantic Model")
DEF_DIR = OUT_DIR / "definition"
WORKSPACE_ID = "3b611871-73f7-4f53-9f86-ff01a7469f86"
GOLD_WH_ID = "2e3e21f6-5f1a-402f-af18-cc67b8945f10"

def lt():
    return str(uuid.uuid4())

def q(name):
    if any(c in name for c in " .-'"):
        return "'" + name.replace("'", "''") + "'"
    return name

def rel(from_table, from_col, to_table, to_col, active=True):
    lines = [f"relationship {lt()}"]
    lines.append(f"\tfromColumn: {q(from_table)}.{from_col}")
    lines.append(f"\ttoColumn: {q(to_table)}.{to_col}")
    if not active:
        lines.append("\tisActive: false")
    lines.append("\tcrossFilteringBehavior: oneDirection")
    return "\n".join(lines)

relationships = []

# Sales Transaction
ST = "Sales Transaction"
relationships += [
    rel(ST, "TransactionDateSK", "Date", "DateKey", active=True),
    rel(ST, "OrderDateSK", "Date", "DateKey", active=False),
    rel(ST, "DeliveryDateSK", "Date", "DateKey", active=False),
    rel(ST, "TransactionHourSK", "Time", "TimeKey", active=True),
    rel(ST, "OrderHourSK", "Time", "TimeKey", active=False),
    rel(ST, "DeliveryHourSK", "Time", "TimeKey", active=False),
    rel(ST, "ChannelSK", "POS Channel", "ChannelSK", active=True),
    rel(ST, "CustomerSK", "Customer", "CustomerSK", active=True),
    rel(ST, "EmployeeSK", "Employee", "EmployeeSK", active=True),
    rel(ST, "ProductSK", "Product", "ProductSK", active=True),
    rel(ST, "StoreSK", "Store", "StoreSK", active=True),
    rel(ST, "PromotionSK", "Promotion", "PromotionSK", active=True),
]

# Purchase Transaction
PT = "Purchase Transaction"
relationships += [
    rel(PT, "TransactionDateSK", "Date", "DateKey", active=True),
    rel(PT, "OrderDateSK", "Date", "DateKey", active=False),
    rel(PT, "DeliveryDateSK", "Date", "DateKey", active=False),
    rel(PT, "ShipDateSK", "Date", "DateKey", active=False),
    rel(PT, "TransactionHourSK", "Time", "TimeKey", active=True),
    rel(PT, "OrderHourSK", "Time", "TimeKey", active=False),
    rel(PT, "DeliveryHourSK", "Time", "TimeKey", active=False),
    rel(PT, "ShipHourSK", "Time", "TimeKey", active=False),
    rel(PT, "VendorSK", "Vendor", "VendorSK", active=True),
    rel(PT, "EmployeeSK", "Employee", "EmployeeSK", active=True),
    rel(PT, "ProductSK", "Product", "ProductSK", active=True),
    rel(PT, "StoreSK", "Store", "StoreSK", active=True),
]

# Absent Fact
AF = "Absent Fact"
relationships += [
    rel(AF, "EmployeeSK", "Employee", "EmployeeSK", active=True),
    rel(AF, "StoreSK", "Store", "StoreSK", active=True),
    rel(AF, "AbsentDateSK", "Date", "DateKey", active=True),
    rel(AF, "Absent_CategorySK", "Absent Category", "Absent_CategorySK", active=True),
]

# Misconduct Fact
MF = "Misconduct Fact"
relationships += [
    rel(MF, "EmployeeSK", "Employee", "EmployeeSK", active=True),
    rel(MF, "StoreSK", "Store", "StoreSK", active=True),
    rel(MF, "MisconductDateSK", "Date", "DateKey", active=True),
    rel(MF, "MisconductSK", "Misconduct", "MisconductSK", active=True),
    rel(MF, "DecisionSK", "Decision", "DecisionSK", active=True),
]

# Overtime Fact
OF = "Overtime Fact"
relationships += [
    rel(OF, "EmployeeSK", "Employee", "EmployeeSK", active=True),
    rel(OF, "OverTimeDateSK", "Date", "DateKey", active=True),
    rel(OF, "Overtime_StartTimeSK", "Time", "TimeKey", active=True),
    rel(OF, "Overtime_EndTimeSK", "Time", "TimeKey", active=False),
]

(DEF_DIR).mkdir(parents=True, exist_ok=True)
(DEF_DIR / "relationships.tmdl").write_text("\n\n".join(relationships) + "\n", encoding="utf-8")
print(f"Wrote {len(relationships)} relationships")

# ============================== model.tmdl ==============================
table_names = [
    "Store", "Product", "Promotion", "POS Channel", "Customer", "Vendor", "Employee",
    "Absent Category", "Decision", "Misconduct", "Date", "Time",
    "Sales Transaction", "Purchase Transaction", "Absent Fact", "Misconduct Fact", "Overtime Fact",
]
model_lines = [
    "model Model",
    "\tculture: en-US",
    "\tdefaultPowerBIDataSourceVersion: powerBI_V3",
    "\tsourceQueryCulture: en-US",
    "",
]
for t in table_names:
    model_lines.append(f"ref table {q(t)}")
model_lines.append("ref expression DirectLakeSource")
(DEF_DIR / "model.tmdl").write_text("\n".join(model_lines) + "\n", encoding="utf-8")
print("Wrote model.tmdl")

# ============================== database.tmdl ==============================
(DEF_DIR / "database.tmdl").write_text(
    "database BluGoldModel\n\tcompatibilityLevel: 1702\n", encoding="utf-8"
)
print("Wrote database.tmdl")

# ============================== expressions.tmdl ==============================
expr = (
    "expression DirectLakeSource =\n"
    "\t\tlet\n"
    f'\t\t\tSource = AzureStorage.DataLake("https://onelake.dfs.fabric.microsoft.com/{WORKSPACE_ID}/{GOLD_WH_ID}", [HierarchicalNavigation=true])\n'
    "\t\tin\n"
    "\t\t\tSource\n"
    f"\tlineageTag: {lt()}\n"
)
(DEF_DIR / "expressions.tmdl").write_text(expr, encoding="utf-8")
print("Wrote expressions.tmdl")

# ============================== definition.pbism ==============================
pbism = '''{
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json",
    "version": "4.2",
    "settings": {
        "qnaEnabled": true
    }
}
'''
(OUT_DIR / "definition.pbism").write_text(pbism, encoding="utf-8")
print("Wrote definition.pbism")
