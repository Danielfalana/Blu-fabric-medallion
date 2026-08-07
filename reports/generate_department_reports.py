"""Generates the PBIR definition for the Blu department reports (Sales, Purchasing,
HR pages) - hand-authored per the format documented in Microsoft's
powerbi-report-authoring skill references (card.md, table.md, authoring.md,
expressions.md). No CLI validation/Desktop preview available in this environment -
structural correctness only, per the explicit user-accepted risk. Codegen only, no
Fabric connection."""
import json
import pathlib
import secrets

OUT = pathlib.Path(r"C:\Users\moyin\OneDrive\Documents\M Fabric Project\reports\Blu Department Reports")
SEMANTIC_MODEL_ID = "b0ffc72c-a076-4974-a70e-9b3026ae720a"

DEF = OUT / "definition"
PAGES = DEF / "pages"

def hexid(n=20):
    return secrets.token_hex(n // 2)

def pageid():
    return "ReportSection" + secrets.token_hex(12)

def col_field(table, column):
    return {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": column}}

def measure_field(table, measure):
    return {"Measure": {"Expression": {"SourceRef": {"Entity": table}}, "Property": measure}}

def projection(field, table, name):
    return {"field": field, "queryRef": f"{table}.{name}", "nativeQueryRef": name}

def card_visual(table, measure, x, y, w=280, h=120):
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.0.0/schema.json",
        "name": hexid(),
        "position": {"x": x, "y": y, "z": 1000, "height": h, "width": w, "tabOrder": 1000},
        "visual": {
            "visualType": "cardVisual",
            "query": {
                "queryState": {
                    "Data": {
                        "projections": [projection(measure_field(table, measure), table, measure)]
                    }
                }
            },
        },
    }

def table_visual(entries, x, y, w=1220, h=480):
    """entries: list of (table, column, is_measure)"""
    projections = []
    for table, name, is_measure in entries:
        field = measure_field(table, name) if is_measure else col_field(table, name)
        projections.append(projection(field, table, name))
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.0.0/schema.json",
        "name": hexid(),
        "position": {"x": x, "y": y, "z": 1000, "height": h, "width": w, "tabOrder": 1001},
        "visual": {
            "visualType": "tableEx",
            "query": {"queryState": {"Values": {"projections": projections}}},
            "objects": {
                "columnHeaders": [{
                    "properties": {
                        "columnAdjustment": {"expr": {"Literal": {"Value": "'growToFit'"}}},
                        "autoSizeColumnWidth": {"expr": {"Literal": {"Value": "true"}}},
                    }
                }]
            },
        },
    }

def column_chart_visual(category_field, value_field, x, y, w=590, h=480):
    cat_table, cat_col = category_field
    val_table, val_measure = value_field
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.0.0/schema.json",
        "name": hexid(),
        "position": {"x": x, "y": y, "z": 1000, "height": h, "width": w, "tabOrder": 1002},
        "visual": {
            "visualType": "columnChart",
            "query": {
                "queryState": {
                    "Category": {"projections": [projection(col_field(cat_table, cat_col), cat_table, cat_col)]},
                    "Y": {"projections": [projection(measure_field(val_table, val_measure), val_table, val_measure)]},
                }
            },
        },
    }

def write_page(name, display_name, visuals):
    pid = pageid()
    page_dir = PAGES / pid
    (page_dir / "visuals").mkdir(parents=True, exist_ok=True)
    page_json = {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.0.0/schema.json",
        "name": pid,
        "displayName": display_name,
        "displayOption": "FitToPage",
        "height": 720,
        "width": 1280,
    }
    (page_dir / "page.json").write_text(json.dumps(page_json, indent=2), encoding="utf-8")
    for v in visuals:
        vdir = page_dir / "visuals" / v["name"]
        vdir.mkdir(parents=True, exist_ok=True)
        (vdir / "visual.json").write_text(json.dumps(v, indent=2), encoding="utf-8")
    return pid


# ============================== SALES PAGE ==============================
sales_visuals = [
    card_visual("Sales Transaction", "Total Sales Revenue", 20, 20),
    card_visual("Sales Transaction", "Total Sales Quantity", 320, 20),
    card_visual("Sales Transaction", "Sales Transaction Count", 620, 20),
    card_visual("Sales Transaction", "Avg Products Per Basket", 920, 20),
    column_chart_visual(("Product", "Product"), ("Sales Transaction", "Total Sales Revenue"), 20, 160, w=590, h=520),
    table_visual([
        ("Store", "Store Name", False),
        ("Sales Transaction", "Total Sales Revenue", True),
        ("Sales Transaction", "Total Sales Quantity", True),
    ], 630, 160, w=630, h=520),
]
sales_pid = write_page("Sales", "Sales", sales_visuals)

# ============================== PURCHASING PAGE ==============================
purchasing_visuals = [
    card_visual("Purchase Transaction", "Total Purchase Cost", 20, 20),
    card_visual("Purchase Transaction", "Purchase Transaction Count", 320, 20),
    card_visual("Purchase Transaction", "Avg Delivery Days", 620, 20),
    card_visual("Vendor", "Vendor Info Changes", 920, 20),
    column_chart_visual(("Vendor", "Vendor Name"), ("Purchase Transaction", "Total Purchase Cost"), 20, 160, w=590, h=520),
    table_visual([
        ("Vendor", "Vendor Name", False),
        ("Purchase Transaction", "Total Purchase Cost", True),
        ("Purchase Transaction", "Total Purchase Quantity", True),
        ("Purchase Transaction", "Avg Delivery Days", True),
    ], 630, 160, w=630, h=520),
]
purchasing_pid = write_page("Purchasing", "Purchasing", purchasing_visuals)

# ============================== HR PAGE ==============================
hr_visuals = [
    card_visual("Absent Fact", "Absence Count", 20, 20),
    card_visual("Misconduct Fact", "Misconduct Count", 320, 20),
    card_visual("Overtime Fact", "Total Overtime Hours", 620, 20),
    card_visual("Employee", "Employee Attribute Changes", 920, 20),
    table_visual([
        ("Employee", "Employee Name", False),
        ("Employee", "Marital Status", False),
        ("Overtime Fact", "Total Overtime Hours", True),
    ], 20, 160, w=600, h=520),
    table_visual([
        ("Store", "Store Name", False),
        ("Absent Fact", "Absence Count", True),
        ("Misconduct Fact", "Misconduct Count", True),
    ], 640, 160, w=620, h=520),
]
hr_pid = write_page("HR", "HR", hr_visuals)

# ============================== pages.json ==============================
(PAGES / "pages.json").write_text(json.dumps({
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.1.0/schema.json",
    "pageOrder": [sales_pid, purchasing_pid, hr_pid],
}, indent=2), encoding="utf-8")

# ============================== report.json / version.json ==============================
(DEF / "report.json").write_text(json.dumps({
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.1.0/schema.json",
    "themeCollection": {
        "baseTheme": {
            "name": "Default",
            "reportVersionAtImport": {
                "visual": "2.0.0",
                "report": "3.1.0",
                "page": "2.0.0",
            },
            "type": "SharedResources",
        }
    },
    "settings": {"useStylableVisualContainerHeader": True},
}, indent=2), encoding="utf-8")
(DEF / "version.json").write_text(json.dumps({
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json",
    "version": "2.0.0",
}, indent=2), encoding="utf-8")

# ============================== definition.pbir ==============================
(OUT / "definition.pbir").write_text(json.dumps({
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
    "version": "4.0",
    "datasetReference": {
        "byConnection": {
            "connectionString": f"semanticmodelid={SEMANTIC_MODEL_ID}"
        }
    }
}, indent=2), encoding="utf-8")

print("Pages:", sales_pid, purchasing_pid, hr_pid)
print("Done.")
