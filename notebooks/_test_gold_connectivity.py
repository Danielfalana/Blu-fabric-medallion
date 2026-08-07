"""
Throwaway test notebook - checks whether pyodbc is available in the Fabric Spark
runtime and whether notebookutils can mint a token for the Warehouse SQL endpoint
from inside a Notebook, before committing to rewriting the Gold build this way.
Results are written to a Delta table (not just printed) since notebook stdout isn't
reliably readable via the REST API - reading a Delta table back is already a proven
mechanism. Not part of the medallion pipeline - delete once gold_transform exists.
"""
import subprocess
import sys

WORKSPACE_ID = "3b611871-73f7-4f53-9f86-ff01a7469f86"
BRONZE_LAKEHOUSE_ID = "c57c1630-f351-49ed-8b11-cb15406913f0"
RESULT_TABLE = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{BRONZE_LAKEHOUSE_ID}/Tables/_connectivity_test_result"

results = {"python_version": sys.version}

try:
    import pyodbc
    results["pyodbc_status"] = f"already available: {pyodbc.version}"
except ImportError:
    try:
        subprocess.run([sys.executable, "-m", "pip", "install", "pyodbc"], check=True, capture_output=True, text=True)
        import pyodbc
        results["pyodbc_status"] = f"installed via pip: {pyodbc.version}"
    except Exception as e:
        results["pyodbc_status"] = f"FAILED: {repr(e)}"

try:
    import notebookutils
    token = notebookutils.credentials.getToken("https://database.windows.net/")
    results["notebookutils_token"] = f"acquired, length={len(token)}"
except Exception as e:
    results["notebookutils_token"] = f"FAILED: {repr(e)}"

try:
    results["odbc_drivers"] = str(pyodbc.drivers())
except Exception as e:
    results["odbc_drivers"] = f"FAILED: {repr(e)}"

row = [(k, v) for k, v in results.items()]
df = spark.createDataFrame(row, schema=["Key", "Value"])
df.write.format("delta").mode("overwrite").save(RESULT_TABLE)
print("Results written.")
