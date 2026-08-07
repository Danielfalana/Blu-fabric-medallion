# Blu Grocery Chain - Fabric Medallion Analytics Platform

Project instructions for Claude Code working in this repository. Full architecture/tool-connection/
implementation plan lives at `C:\Users\moyin\.claude\plans\purring-giggling-pnueli.md`. Word-doc
narrative history (Phase 0-2) at `docs/Project Documentation - Tesca Fabric Build.docx`.

## What this project is

Rebuilding the Blu Grocery Chain analytics solution (830 stores, 74 states) as a Microsoft Fabric
Medallion architecture (Bronze/Silver/Gold/Consumption), replacing the drafted classic on-prem
EDW design (T-SQL staging -> EDW star schema -> SSAS -> Tableau/Power BI). Also intended as a
portfolio piece demonstrating Fabric engineering skills.

## Current status (update this section as phases complete)

| Phase | Status |
|---|---|
| 0 - Local scaffolding | Done |
| 1 - Bus Matrix/STTM review | Done - 3 reviewed workbooks delivered, originals untouched |
| 2 - Fabric/Azure/GitHub environment | Done |
| 3 - Bronze layer build | **Done** - all 9 OLTP tables + 5 lookup tables + 6 HR files loaded (see below) |
| 4 - Silver layer build | **Done** - `silver_lh` built and verified via `silver_transform` Notebook, DQ_Log table added (see below). Carried forward to Phase 5: incremental fact load (see Phase 4 detail) |
| 5 - Gold layer build | **Done** - `gold_wh` with `Dim`/`Fact` schemas, all 12 dimensions + Date/Time + 5 facts built and verified; Gold is never dropped (create-once + real SCD1 upsert / SCD2 version history, `EndDate IS NULL` for open rows, effective-dated Fact joins), append-only facts, and the full incremental Bronze->Silver->Gold load all built and verified end-to-end (see below and "Gold Dim architecture correction") |
| 6 - Consumption (semantic model + reports) | **Done** - semantic model built, verified, and connected to `gold_wh` via Direct Lake; department reports (Sales/Purchasing/HR) built and deployed (see below) |
| 7 - Validation & handover | Not started |

### Phase 3 detail - Bronze is loaded, but NOT via the gateway/pipeline as originally planned

The On-premises Data Gateway (`Dee`) has a persistent, unresolved relay-connectivity error
(`cac.frontend.clouddatahub.net`) when used for actual data movement (Copy Data wizard), even
though the gateway service itself runs fine and its control-plane check reports "Live". Root cause
was NOT found despite thorough diagnosis - ruled out: proxy misconfig, SSL-inspecting antivirus
(only lightweight McAfee WebAdvisor is installed, no full suite), Windows Firewall rules, clock
skew, public Azure outage, and propagation delay (waited 15+ min, restarted twice). If revisiting
this, the next real diagnostic step is exporting gateway diagnostics from the app itself (Settings
-> Export logs) since this session cannot read the gateway's own service-account-level logs
(`C:\Windows\ServiceProfiles\PBIEgwService\...` - permission denied, no admin rights in this
session). A `Bronze_Load_OLTP` Data Pipeline item and an `OLTP Connection` (via gateway) both exist
in the workspace but are unused/non-functional for now - don't build on them until the gateway
issue is actually fixed.

**Instead, Bronze was loaded via direct Python scripts that bypass the gateway entirely:**
- `scripts/bronze_load_oltp.py` - queries `Tesca_ProjOLTP` directly via `pyodbc` (scoped reader
  login) and writes each table as a Delta table straight into `bronze_lh` over OneLake's ADLS
  Gen2-compatible endpoint (`abfss://.../onelake.dfs.fabric.microsoft.com/...`), authenticated with
  an `az account get-access-token --resource https://storage.azure.com/` bearer token. Adds
  `_ingested_at` and `_source_system` columns. Large tables (SalesTransaction 1.1M rows,
  PurchaseTransaction 221K rows) are written in 150,000-row chunks (`CHUNK_ROWS`) - a single-shot
  write of the full table reliably times out (repeated `HTTP error: error sending request` after
  180s/5 retries on the giant single PUT). Run per-table: `python scripts/bronze_load_oltp.py
  <TableName> [<TableName> ...]` (no args = all 9 tables).
- `scripts/bronze_load_files.py` - uploads the raw HR CSVs byte-for-byte into `bronze_lh`'s Files
  area at `Files/hr/<original_filename>` (flat, no date-partition folder - see naming rationale in
  the script's docstring: this is a one-time historical bulk load, not a recurring daily drop, so a
  bare calendar-date folder would be misleading). Run: `python scripts/bronze_load_files.py`.
- Both scripts need a live `az login` session (see Rules below for the PowerShell-only quirk) and
  read `SQL_PASSWORD` from `.env`.
- **Cleanup pending**: an earlier version of the file loader used a bad naming convention
  (`Files/hr_source/2026-08-04/...` and `Files/hr_source/test/...`). Corrected files now live at
  `Files/hr/<filename>`. The old mis-named folders are still sitting in the Lakehouse - ask the user
  to delete them via the Fabric portal (Claude does not hard-delete cloud data).
- Fabric resource IDs for this: `bronze_lh` Lakehouse id `c57c1630-f351-49ed-8b11-cb15406913f0`.
- **Bronze completeness gap found and fixed during Phase 4**: the original table list above
  (`bronze_load_oltp.py`'s `TABLES`) was derived from the STTM's dimension/fact names, which missed
  5 normalized lookup tables that exist in `Tesca_ProjOLTP` but never appear as their own STTM row
  (they're folded into other dimensions via a join): `City` (613 rows, under Store/Customer/Vendor),
  `State` (74 rows), `Department` (7 rows, under Product), `PromotionType` (7 rows, under Promotion),
  `MaritalStatus` (5 rows, under Employee). Found by querying `INFORMATION_SCHEMA.TABLES` directly
  against the live database rather than trusting the STTM's table list - now added to `TABLES` and
  loaded. **Lesson generalized into a standing rule**: a design document (STTM/Bus Matrix/plan file)
  describes target intent, not necessarily an exhaustive source-table inventory - always confirm
  against the live schema, not the document, when completeness matters.

### Phase 4 detail - Silver is a Lakehouse (`silver_lh`) built by ONE PySpark Notebook, not a Warehouse

**Architecture decision**: Silver was originally planned as `silver_wh` (Warehouse, T-SQL staging
logic ported from the drafted on-prem STTM). This changed because a Fabric **Lakehouse's SQL
analytics endpoint is read-only** - no `INSERT`/`CREATE TABLE`/stored procs via T-SQL, ever, gateway
or not. Since the HR CSVs live as raw files in `bronze_lh/Files/hr/` (not Delta tables), no T-SQL
engine can read them at all (Warehouse/Lakehouse SQL endpoints only expose the Tables area). Rather
than split Silver across two engines (Notebook to promote HR CSVs to Delta + T-SQL for everything
else), the whole Silver transform runs in **one Fabric Notebook** (`notebooks/silver_transform.py`,
deployed as the Fabric Notebook item `silver_transform`, id `08254667-3354-4744-8619-46f8d9caf5d9`),
writing Delta tables into `silver_lh` (id `681ea8c3-8a77-4b81-990b-51ca76c27176`). `gold_wh` (Warehouse)
is unchanged for Gold - Gold needs writable T-SQL for the dimensional model and Direct Lake consumption,
and by then everything is already structured Delta tables (no raw files to read), so the Lakehouse
read-only constraint doesn't apply there.

**Deployment mechanism**: `scripts/fabric_create_item.py` (generic Fabric item creator, service
principal client-credentials auth) and `scripts/deploy_and_run_notebook.py` (packages a local `.py`
file as a Fabric Notebook's `ipynb` definition via the Items API, creates-or-updates it, triggers a
`RunNotebook` job, polls to completion). Re-run `python scripts/deploy_and_run_notebook.py
notebooks/silver_transform.py silver_transform` any time the transform logic changes.

**Every transform decision in `silver_transform.py` is grounded in a live-verified fact, not the
STTM's say-so** - two real bugs were caught this way before running anything in Fabric:
- `Store` has its **own** `StateID` column (in addition to `CityID`), and it **disagrees with the
  City-derived state for 86 of 830 rows** (~10.4%). Confirmed by joining `Store.CityID -> City.StateID`
  and comparing to `Store.StateID` directly - not assumed. Investigated further: the pattern points to
  synthetic-data noise (city names that exist in multiple real countries/regions - `Birmingham`
  England vs. Alabama, `Cambridge` England vs. Massachusetts, German cities paired with mismatched
  German states - and Store's own StateID is internally inconsistent even for the *same* CityID in
  several cases, e.g. CityID 139/232/474/489 each have multiple different wrong Store.StateID values
  pointing at one real city). **User decision: trust the City-derived join** (matches the originally
  reviewed STTM logic) - Store's own raw `StateID` is dropped. Documented as a logged data-quality
  finding, not silently resolved.
- `Employee.MaritalStatus` (the FK integer) and `MaritalStatus.MaritalStatus` (the lookup's text
  value) share the identical column name - renamed the lookup's column before joining rather than
  relying on post-join DataFrame-reference disambiguation.
- The STTM's HR dedup rules (Absent_Fact keep-MIN, Misconduct_Fact keep-MAX by a legacy IDENTITY
  column) were verified against real duplicate counts before implementing, not assumed to be
  defensive/no-op: `absent_data.csv` has 143,292 duplicate `(empid, absent_date)` combos (160,437
  extra rows) out of 1,048,575; `misconduct_trans.csv` has 131,418 duplicate `(empid, misconduct_date)`
  combos (146,514 extra rows) among its 999,999 non-blank rows (48,576 fully-blank, ~4.6%, confirmed
  matching the earlier finding); `hr_misconduct.csv` has 5 exact duplicate rows out of 10;
  `OvertimeData.csv` (502,493 rows) is `latin1`-encoded, not UTF-8 (fails plain `pd.read_csv`), has
  mixed `/`/`-` date separators (both day-first), and 3 exact duplicate rows.
- Since the legacy IDENTITY columns used for MIN/MAX tie-breaking had no real business meaning (just
  load order), the dedup uses `row_number()` over the file's natural row order as a proxy - which
  specific duplicate survives is arbitrary; this was flagged to and accepted by the user.

**Post-run verification** (all read back live from `silver_lh`, not just trusted from the "Completed"
job status): row counts match expected math exactly - `Absent_Fact` 888,138 (1,048,575 - 160,437),
`Misconduct_Fact` 853,485 (999,999 - 146,514), `Misconduct` (lookup) 5 (10 - 5 dupes), `Promotion` 61
(60 + 1 unknown-member sentinel row, `PromotionID = -1`, added per the `Control.Anomalies` finding
below), `Overtime_Fact` 502,485 (502,493 - 8 same-day dupes at the coarser `(EmployeeNo, OverTimeDate)`
grain), and all non-deduped tables (Store 830, Product 40, Customer 999, Vendor 159, Employee 839,
SalesTransaction 1,100,500, PurchaseTransaction 221,000) match Bronze exactly.

**Carried-forward requirement for Phase 5 (Gold) - incremental fact load**: user wants Bronze->Silver
for FACT tables (SalesTransaction, PurchaseTransaction, Absent_Fact, Misconduct_Fact, Overtime_Fact)
to only bring in "yesterday's data, OR data that's in Bronze but not yet resolved in Gold up to
yesterday" - i.e. a daily watermark plus a Bronze-vs-Gold anti-join catch-up, mirroring the original
on-prem design's `IF COUNT(*) FROM EDW.SalesTransaction = 0` full-load/incremental branch. **This
can't be implemented yet because `gold_wh` doesn't exist** - the whole point is comparing against
Gold's existing rows, which requires Gold's fact tables to physically exist first. Explicit sequencing
agreed with the user: keep Silver's current full-reload behavior for now (already built and verified),
and build the real incremental logic (likely a Spark JDBC read of `gold_wh`'s SQL endpoint to check
existing `TransactionID`s, or an equivalent watermark/anti-join) as part of Phase 5, once Gold's fact
tables exist to check against. Don't lose this requirement - it wasn't optional, just sequenced.

**DQ_Log table (built)**: a generic Delta table in `silver_lh` (`Tables/DQ_Log`), columns
`RunTimestamp, SourceTable, RuleName, RecordKey, RowCount, Detail`, modeled on the legacy
`Control.Anomalies` table. Unlike every other Silver table (`overwrite`), this one **appends**
across runs so trends are visible over time. Hybrid granularity per user decision: row-level entries
for findings tied to a specific business key (`Store_StateID_Mismatch` - 86 rows, one per affected
`StoreID`; `PromotionFK_UnknownMember` - currently 0 rows, see below), summary entries with a
`RowCount` for pure dedup/filter counts (`Absent_Dedup` 160,437; `Misconduct_BlankRowFilter` 48,576;
`Misconduct_Dedup` 146,514; `Misconduct_Lookup_Dedup` 5; `Overtime_Dedup` 8) - all verified to match
the counts found during manual investigation exactly. Implementation lives inline in each relevant
`build_*` function via `log_row_level()`/`log_summary()` helpers, written once at the end via
`write_dq_log()` - no separate job/pass needed.

**Important nuance on `PromotionFK_UnknownMember`**: the defensive remap-to-`-1` logic exists because
of a real historical finding (2.96M anomalies logged in the legacy `Tesca_ProjControl.Control.Anomalies`
table, all `SalesTransaction` rows with an unresolved `PromotionID`), but a live check against the
*current* `Tesca_ProjOLTP` snapshot found **zero** rows with this problem today - every `PromotionID`
already resolves cleanly. The fallback logic and its log rule stay in place as a defensive safeguard
(cheap to keep, protects against a known historical failure mode), but it correctly produces zero log
entries right now - that's expected, not a bug.

Also found via this same fact-check discipline: `absent_data.csv` has the identical mixed `/`/`-`
date-separator problem as `OvertimeData.csv` (275 raw rows like `17/06/2026`), which the original
Silver script didn't handle since only `OvertimeData.csv` had been checked for it. Fixed in
`build_absent_fact()` the same way (normalize separators before parsing) and re-verified: null
`AbsentDate` count went from 242 to 0. `misconduct_trans.csv` was checked too and is clean.

### Phase 5 detail - Gold (`gold_wh`) built via direct T-SQL, connected the same way as Bronze (bypass gateway)

**Connection**: `gold_wh` (Warehouse, id `2e3e21f6-5f1a-402f-af18-cc67b8945f10`, SQL endpoint
`f5lxhg36d4buvdqvhaz5wqlpbq-oemgco7xonju7h4g74a2oru7qy.datawarehouse.fabric.microsoft.com`)
is reachable directly over the internet - no gateway needed, same "your machine already
has access, no need for Fabric to reach into your network" reasoning as Bronze. Auth: the
`Tesca-Fabric-Automation` service principal via client-credentials, but with resource scope
`https://database.windows.net/.default` (not the Fabric API scope) exchanged for a token
passed to `pyodbc` via `SQL_COPT_SS_ACCESS_TOKEN` (`attrs_before={1256: token_struct}`).
Reusable helper: `scripts/gold_sql.py` (`get_connection()`, `run_script()`).

**Schemas**: `Dim` and `Fact` in `gold_wh` (plain `CREATE SCHEMA`, no issue - Warehouses are
full T-SQL). Silver **was rebuilt with `Retail`/`Hr` schemas** (user decision) - confirmed live
that Fabric Lakehouses only support schemas if created with `creationPayload: {"enableSchemas":
true}` at creation time, and there's no retrofit onto an existing non-schema-enabled Lakehouse
(the original `silver_lh`/`bronze_lh` predate this being known). Rebuild sequence actually used:
1. Created a new schema-enabled Lakehouse as `silver_lh_v2` (temp name, kept the original intact
   as a fallback throughout).
2. Updated `notebooks/silver_transform.py`: `write_silver()` now takes a `schema=` param, writing
   to `Tables/<Schema>/<name>` - `Retail` for the 9 OLTP-sourced tables, `Hr` for the 6 HR-sourced
   tables, `dbo` for the cross-cutting `DQ_Log`. Re-ran the notebook against the new Lakehouse.
3. **Found a real sync-delay gotcha**: right after the notebook run, `silver_lh_v2`'s SQL
   analytics endpoint showed **zero** tables in any schema (`INFORMATION_SCHEMA.TABLES` empty
   except system schemas) - looked alarming, but a direct OneLake folder listing and a direct
   `deltalake` read both confirmed the actual Delta data was 100% present and correct
   (`Tables/Retail`, `Tables/Hr`, `Tables/dbo` all existed with valid data). This was purely a
   metadata-sync propagation delay on the schema-enabled Lakehouse's SQL endpoint, not a write
   failure - confirmed by polling `INFORMATION_SCHEMA.TABLES` every 15s until all 16 tables
   appeared (resolved on the very next check). Don't panic and don't guess if this recurs -
   verify the physical Delta files directly first, exactly like this.
4. Updated `sql/gold/02_dimensions.sql` and `03_facts.sql` to read from `silver_lh_v2.Retail.*`/
   `silver_lh_v2.Hr.*`, re-ran both - all row counts and NULL-surrogate-key checks matched the
   pre-rebuild numbers exactly.
5. Renamed items to swap identity: old `silver_lh` -> `silver_lh_old`, `silver_lh_v2` -> `silver_lh`
   (item IDs don't change on rename; `.env`'s `FABRIC_SILVER_LAKEHOUSE_ID` was updated to the new
   Lakehouse's ID `d8258430-89ae-44fe-a59d-660300de60ed`). **Note**: renaming to a just-freed name
   isn't instant - the first attempt failed with `ItemDisplayNameNotAvailableYet`, needed one retry
   ~15s later. Updated `sql/gold/*.sql` to reference `silver_lh.*` (not `silver_lh_v2.*`) afterward.
6. Re-verified the final state end-to-end (dims + facts rebuilt against the renamed `silver_lh`,
   all counts/null-checks still matching) - this is the current live state.

**Pending cleanup** (Claude doesn't hard-delete cloud items - ask the user): `silver_lh_old` (the
original non-schema-enabled Lakehouse, now superseded and safe to delete once you've spot-checked
the new one), the disposable `zzz_schema_test` Lakehouse used to verify the `enableSchemas` flag,
a leftover empty `dbo._Tally` scratch table in `gold_wh` from an abandoned T-SQL tally-table
approach (see below), the throwaway `_test_gold_connectivity` Notebook item, and the
`_connectivity_test_result` Delta table it wrote into `bronze_lh` - all harmless, none removed yet.

**Three new Fabric Warehouse T-SQL constraints found and fixed by direct live testing**
(none of these are documented assumptions - each failed once, then was corrected):
1. `DATETIME2` requires explicit precision (`DATETIME2(6)`, not bare `DATETIME2`).
2. `IDENTITY` columns must be `BIGINT` (not `INT`), and cannot specify `SEED`/`INCREMENT` -
   must be exactly `BIGINT IDENTITY`, no parentheses.
3. A system catalog view (e.g. `sys.all_columns`) cannot be combined with an `INSERT` into a
   user table in the same distributed query ("references an object that is not supported in
   distributed processing mode") - this killed the standard T-SQL tally-table pattern for
   generating `Dim.Date`. Recursive CTEs are also rejected (`MAXRECURSION` hint not allowed).
   **Fix**: `Dim.Date`/`Dim.Time` are generated in Python (`scripts/gold_build_dim_date_time.py`)
   and bulk-loaded via `pyodbc` `executemany` with `cur.fast_executemany = True` (plain
   `executemany` without this was too slow - ~1000 rows per few minutes; with it, comparable
   to the SQL-side approach). Date range: 2017-01-01 to 2027-12-31, computed from the real
   min/max across every Silver fact table's date columns, not the drafted STTM's `@Year = 2040`.

**Cross-database query confirmed working live**: `gold_wh` reads `silver_lh` directly via
three-part naming (`silver_lh.dbo.Store`), no gateway, same workspace. This is what all the
dimension/fact builds are built on.

**SUPERSEDED - re-architected to run natively, per explicit user instruction ("I dont want
any of the script written externally so far there is no blocker")**: Gold was originally built
by running `sql/gold/01_dim_date_time_ddl.sql` + `scripts/gold_build_dim_date_time.py` (data) ->
`sql/gold/02_dimensions.sql` -> `sql/gold/03_facts.sql` via `scripts/gold_sql.py`'s `run_script()`
- a local Python/`pyodbc` connection from this machine straight to `gold_wh`'s SQL endpoint. This
was **not** justified by any real blocker (unlike Bronze's gateway issue) - both `silver_lh` and
`gold_wh` are already inside Fabric, in the same workspace, so a native path was always possible.
It was done that way purely out of convenience (reusing the Bronze-era token/pyodbc plumbing, and
faster local iteration while debugging the Warehouse T-SQL quirks above). Called out by the user
and rebuilt as **`notebooks/gold_transform.py`** (Fabric Notebook item `gold_transform`, id
`66217506-7c8e-4198-b1d4-da5cda70fe38`) - runs entirely inside Fabric:
- Uses `notebookutils.credentials.getToken("https://database.windows.net/")` to mint the Warehouse
  token **from inside the notebook's own execution identity** - no service principal secret
  embedded at all, an improvement over the old external approach. Confirmed live (via a throwaway
  test notebook, `_test_gold_connectivity`, results written to a Delta table since notebook stdout
  isn't reliably readable via the REST API) that `pyodbc` is preinstalled in the Fabric Spark
  runtime and `notebookutils.credentials.getToken` works, before committing to the rewrite.
  Uses `pyodbc` (ODBC Driver 18, not 17) over that token to run the same T-SQL against `gold_wh` -
  a Warehouse still needs writes to go through its own T-SQL engine (unlike a Lakehouse, Spark can't
  write directly to its storage), so this is the correct native mechanism, not a workaround.
- `Dim.Date`/`Dim.Time` row generation still happens in Python (same reasoning as before - Fabric
  Warehouse rejects the T-SQL tally-table pattern), just running inside the notebook now instead of
  on this machine.
- The dimension/fact T-SQL (`02_dimensions.sql`/`03_facts.sql` content) is embedded directly in the
  notebook as string constants, assembled from the original `.sql` files by a one-off local script
  (not itself a data-mover - it only concatenates source text). **Maintenance note**: if
  `sql/gold/02_dimensions.sql`/`03_facts.sql` are edited going forward, `notebooks/gold_transform.py`
  needs to be regenerated/re-synced by hand - they're not auto-linked.
- Re-ran end to end and re-verified: every row count and NULL-surrogate-key check matches the old
  external-script build exactly (Dim.Store 830, ... Fact.SalesTransaction 1,100,500 with zero null
  SKs, etc.) - the rebuild changed *where* the code runs, not what it does.
- **Full end-to-end re-verification done** after the lineage-metadata experiments (see below): all
  14 Bronze tables, all 15 Silver tables (`Retail`/`Hr`), `DQ_Log` (182 rows = 91+91 from two clean
  runs, confirming deterministic append behavior), and all 17 Gold tables (12 dims + 5 facts) all
  match expected counts exactly, zero NULL surrogate keys anywhere. Also found and fixed a real
  latent bug in the process: the lineage-metadata blocks added directly to the Fabric-hosted
  notebook definitions (via `attach_notebook_lakehouses.py` and the metadata test below) were never
  synced back to the local `notebooks/*.py` source files - a future redeploy via
  `deploy_and_run_notebook.py` from the stale local files would have silently wiped the lineage fix.
  Fixed by re-fetching both deployed definitions and overwriting the local files to match exactly.
- `scripts/gold_sql.py` is **kept**, but only for read-only verification queries from this machine
  (checking row counts, NULL checks) - not for building/moving data. This is treated the same as
  verifying Bronze/Silver via direct Delta reads from this machine, which was never in question -
  reading to check is different from writing/transforming externally.
- `scripts/gold_build_dim_date_time.py` is now dead (superseded), left in place as a record, same
  treatment as the earlier dead `sql/gold/01_dim_date_time.sql`.
- **New standing rule** (added to Operational rules below): don't write data-moving/transforming
  logic in an external script unless there's a documented, real blocker (like Bronze's gateway) -
  default to a native Fabric Notebook/Pipeline even if it's more convenient to prototype locally.

**Dimensions built** (10, all row counts verified to match Silver exactly): `Dim.Store` (830),
`Dim.Product` (40), `Dim.Promotion` (61, includes the `-1` unknown-member row), `Dim.POSChannel`
(14), `Dim.Customer` (999), `Dim.Vendor` (159), `Dim.Employee` (839), `Dim.AbsentCategory` (8),
`Dim.Decision` (6), `Dim.Misconduct` (5), plus `Dim.Date` (4,017 rows) and `Dim.Time` (24 rows).
This is the FIRST-EVER Gold load, so every SCD2 dim (`Product`, `Vendor`, `POSChannel`,
`Employee`) seeds a baseline: `StartDate` = load date, `EndDate` = `'9999-12-31'`, `Active` = 1 -
no real history to represent yet. Employee's SCD Type 2 for MaritalStatus is implemented as a
whole-row SCD2 (not a separate mini-dimension) for simplicity on this initial load.

**Facts built** (5, all row counts verified to match Silver exactly, ZERO NULL surrogate keys
across every join - checked, not assumed): `Fact.SalesTransaction` (1,100,500), `Fact.PurchaseTransaction`
(221,000), `Fact.AbsentFact` (888,077), `Fact.MisconductFact` (853,485), `Fact.OvertimeFact`
(502,485). `TransactionID` was deliberately added to both transaction facts (the drafted
`EDW.SalesTransaction`/`EDW.PurchaseTransaction` DDL only had `TransactionNO`) specifically so
a future incremental Gold append has a guaranteed-unique key to anti-join against.

### Incremental-load feature - built, tested, and verified end-to-end

**Design (user-specified)**: Dims never cross-check Gold - they always fully truncate+reload in
Silver (unchanged) and fully rebuild in Gold every run (unchanged). Only FACT tables load
incrementally: Bronze->Silver only brings in rows with business date `<= yesterday` that aren't
already reflected in Gold (checked via a live query against `gold_wh`) - this single condition
covers both "yesterday's new data" and "self-healing catch-up after a missed/failed run" without
a separate branch, since on a normal schedule yesterday's data can never already be in Gold.

**Why this required two prerequisite fixes, both now in place:**
1. **Gold facts must be append-only** (`sql/gold/03_facts.sql`, embedded in
   `notebooks/gold_transform.py`) - changed from `DROP TABLE IF EXISTS` + `CREATE` (a full
   replace every run) to `IF OBJECT_ID(...) IS NULL CREATE TABLE` (created once) + `INSERT`
   guarded by `WHERE NOT EXISTS`. Without this, the first incremental Silver batch (a tiny daily
   slice) would have replaced all previously accumulated Gold history.
2. **Gold dimension surrogate keys must be deterministic** (`sql/gold/01_dim_date_time_ddl.sql`,
   `02_dimensions.sql`) - changed from `BIGINT IDENTITY` to `SK = business key value` directly
   (e.g. `StoreSK = StoreID`, `TimeKey = Hour`; `DateKey` was already a deterministic
   YYYYMMDD-derived value). At the time this was written, Dims still fully rebuilt every run -
   **this assumption was later corrected, see "Gold Dim architecture correction" below**: it was
   never actually said Gold Dims should be fully rebuilt, only that Silver's Dim loads don't need
   to cross-check Gold the way Facts do. Once Facts stopped being dropped, an `IDENTITY`-based
   Dim rebuild would silently reassign every surrogate key on each run, corrupting every
   already-accumulated Fact row's FK reference to point at a different (or nonexistent) business
   key. Deriving SK straight from the business key means a rebuild always reproduces the same SK
   for the same key, so old Fact references stay valid indefinitely.

**HR facts needed a different check than Sales/Purchase, and this was flagged and solved
correctly**: `Fact.SalesTransaction`/`Fact.PurchaseTransaction` carry `TransactionID` directly, so
"already in Gold" is a trivial `SELECT DISTINCT TransactionID`. `Fact.AbsentFact`/
`Fact.MisconductFact`/`Fact.OvertimeFact` only store surrogate FKs, no raw business values - the
fix is reconstructing the real business key via a join back through `Dim.Employee`/`Dim.[Date]`
(e.g. `SELECT DISTINCT em.EmployeeID, dd.[Date] FROM Fact.AbsentFact f JOIN Dim.Employee em ON
em.EmployeeSK=f.EmployeeSK JOIN Dim.[Date] dd ON dd.DateKey=f.AbsentDateSK`) before comparing
against Silver's own `(EmployeeID, AbsentDate)` columns. `notebooks/silver_transform.py`'s
`apply_incremental_filter()` does this generically; each fact-builder passes its own gold_query.
Same connectivity mechanism as `gold_transform.py`: `notebookutils.credentials.getToken()` +
`pyodbc`, no embedded secret, fully native (no external script - consistent with the standing rule).

**Real bug found and fixed during the migration** (not just a design risk - it actually happened):
when the new append-only Gold facts first ran against tables that already existed from a prior
run, `Fact.AbsentFact`/`MisconductFact`/`OvertimeFact` had no duplicate guard yet (only
Sales/Purchase did, reasoning "Silver's filter is the only defense needed" - wrong, since Silver's
filter wasn't live yet at that exact transition point) and silently **doubled** (Silver still held
full history on that one run). Caught immediately by re-verifying row counts after the run (not
just trusting job status), fixed by adding the same `WHERE NOT EXISTS` guard (via the
Dim-reconstructed grain) to all three HR facts, and cleaning up the doubled rows via a one-time
native cleanup notebook (`notebooks/_fix_hr_fact_duplicates.py` - truncated just those 3 tables
and re-inserted from Silver's still-full-history state at the time, using the now-guarded logic).

**Full verification performed, not assumed**:
- Deterministic SK confirmed live: `StoreSK == StoreID` and `TimeKey == Hour`, zero mismatches.
- Gold rebuild confirmed idempotent: re-ran `gold_transform` after the fix with no row-count change.
- Silver's incremental filter confirmed working correctly: since Gold already has full history
  through 2026-12-31 (well past "yesterday"), Silver's fact tables correctly came back **empty**
  (0 rows each) after the first incremental run - the expected terminal steady-state, not a bug,
  proving the anti-join correctly recognizes "already caught up."
- Gold confirmed stable against an empty Silver source: re-ran `gold_transform` once more, all 17
  tables (12 dims + 5 facts) came back byte-identical to before - zero side effects from a
  no-new-data run.

### Gold Dim architecture correction - real SCD1/SCD2 history, Gold never dropped

**User correction that triggered this**: "Gold is not meant to be dropped and created again. Only
the silver layer is meant to be truncated not dropped." The earlier "Dims fully rebuild every run"
design (see above) was Claude's own wrong extrapolation from an unrelated Silver-layer decision
("Dim tables don't need to be cross-checked with Gold" meant Silver's own Dim loads don't need an
anti-join against Gold the way Facts do - it never meant Gold's Dims should be dropped/rebuilt).
Caught before Phase 6 (Consumption) built on top of the wrong assumption, since several analytic
requirements (3, 5, 6, 7 - POS device replacement frequency, vendor info change impact, product
rebranding effect on sales, marital status effect on overtime) are fundamentally unanswerable
without real attribute history, which a full-rebuild-every-run design can never retain.

**New design**: every Gold table (`Dim.*`, `Fact.*`, `Dim.Date`, `Dim.Time`) is created ONCE
(`IF OBJECT_ID(...) IS NULL`) and never dropped again.
- **SCD Type 1 dims** (Store, Promotion, Customer, AbsentCategory, Decision, Misconduct): real
  UPSERT - `UPDATE` changed attributes in place (only rows that actually changed, so
  `LastAdjusted` stays meaningful), `INSERT` any new business key. `SK = business key`, unchanged
  forever since there's only one row per key.
- **SCD Type 2 dims** (Product; POSChannel on `DeviceModel`/`SerialNo`; Vendor except
  `VendorID`/`VendorNo`; Employee whole-row) now accumulate REAL version history: a changed row is
  closed out (`EndDate` = a real date, `Active = 0`) and a new active row is inserted
  (`EndDate = NULL`, `Active = 1`) - **`NULL` for "still active," not a `9999-12-31` sentinel**,
  per explicit user correction. `StartDate` for a brand-new business key's first-ever version is
  `2017-01-01` (the real earliest business date across every Silver fact table, confirmed live -
  not an arbitrary epoch like `1900-01-01`); a version replacing a just-closed one gets
  `StartDate` = today (the real change-detection date).
- **Dim.Date/Dim.Time**: insert-missing-only (`gold_transform.py` diffs against existing
  `DateKey`/`TimeKey` values), a no-op once the full 2017-2027 range exists - no more
  truncate+reload.
- **Fact joins to the 4 SCD2 dims are now effective-dated**, and NULL-aware (not a plain
  `BETWEEN`, since `BETWEEN` against a `NULL` upper bound is always false):
  `<event date> >= <dim>.StartDate AND (<dim>.EndDate IS NULL OR <event date> <= <dim>.EndDate)`.
  SCD Type 1 dims keep a plain business-key join (only ever one row per key).
- **SCD2 surrogate key scheme**: `SK = BusinessKey * 10000 + VersionNumber` (not `IDENTITY` -
  Fabric Warehouse's `IDENTITY` can't take a custom `SEED`, and these tables already had rows
  keyed 1..N from the earlier deterministic-SK era, so a plain `IDENTITY` starting at 1 would
  collide with existing business-key values).

**One-time reset performed** (user-approved: "One-time clean reset" - the data accumulated so far
was all repeated test/build-phase rebuilds, not real production history): a one-off notebook
(`notebooks/_reset_gold_for_scd2_migration.py`, flagged for cleanup like `_fix_hr_fact_duplicates`)
dropped every Gold table once, `silver_transform` was re-run to bring Silver's fact tables back to
full history (Gold being empty meant the incremental anti-join found nothing to exclude), then the
corrected `gold_transform` rebuilt everything fresh under the new architecture. After this single
reset, Gold is never dropped again.

**A real, live-verified Fabric Warehouse T-SQL gotcha found and fixed** (SQL error 8124,
"Multiple columns are specified in an aggregated expression containing an outer reference"): the
next-version-number lookup in each SCD2 `INSERT` must not combine the outer-referenced business
key column with the local aggregated column inside the same `MAX(...)` call -
`MAX(dd.ProductSK - s.ProductID * 10000)` fails, but `MAX(dd.ProductSK) - s.ProductID * 10000`
(aggregate purely local, subtract the outer reference outside the aggregate) works. Found by
testing the exact failing SQL directly against `gold_wh` via `scripts/gold_sql.py` (read-only-
adjacent diagnostic testing, same precedent as the Phase 5 T-SQL constraint discoveries) after two
full notebook run cycles returned only a generic "Spark session cancelled" error with no SQL
detail - notebook stdout isn't reliably readable via the REST API, so error-logging infrastructure
(`log_error_to_silver()` in `gold_transform.py`, writing to `silver_lh` via the same
`abfss://` path pattern as `write_silver()`) was added as a permanent safety net for future
failures, after an initial version of it silently failed to write (fixed: must use the full
`abfss://` path, not a bare relative path, and must be wrapped in its own `try/except` so a
logging failure never masks the real error).

**A second real bug, self-inflicted**: a Python `re.sub` used to regenerate `gold_transform.py`'s
embedded SQL constants matched on the first escaped quote inside the SQL/comments and silently
truncated the replacement, leaving corrupted, unparseable Python in the deployed notebook (caught
locally via `ast.parse()` before the next redeploy would have wasted another run cycle) - fixed by
rebuilding the whole file from a validated header/footer split plus `repr()`-escaped SQL constants,
checked with `ast.parse()` before every write from then on.

**Tested live before rolling out to all 4 SCD2 dims** (per explicit user request): simulated a POS
device reassignment on `ChannelID = 1` directly against `gold_wh` (a literal test `DeviceModel`/
`SerialNo` value, not real Silver data, deleted afterward) - confirmed the old version correctly
got a real bounded `EndDate` and `Active = 0`, and the new version got
`StartDate = today` / `EndDate = NULL` / `Active = 1`. This is what makes Requirement 3 (POS device
replacement frequency) genuinely answerable for the first time.

**Full verification performed, not assumed** (after the one-time reset + corrected rebuild): all
12 Gold dims and 5 facts came back at their expected row counts (`Dim.Product` 40, `Dim.POSChannel`
14, `Dim.Vendor` 159, `Dim.Employee` 839, `Fact.SalesTransaction` 1,038,036,
`Fact.PurchaseTransaction` 213,346, `Fact.AbsentFact` 852,137, `Fact.MisconductFact` 818,905,
`Fact.OvertimeFact` 475,213 - all lower than the earlier "full history through 2027" numbers
because the incremental filter correctly excludes transaction dates after yesterday, 2026-08-04,
which is expected/correct, not a bug); zero rows anywhere still carrying the old `9999-12-31`/
`1900-01-01` sentinels; every currently-active SCD2 row confirmed `EndDate IS NULL` and
`StartDate = '2017-01-01'`; zero `NULL` surrogate keys across all five Fact tables' joins to every
SCD2 dim, checked directly, not sampled.

**A second real edge-case bug found via live round-trip testing** (user explicitly asked to verify
"a new data point comes in to retire the old one" using the *actual* `JOIN ... silver_lh` detection
logic, not a hardcoded test shortcut): running the real close-out+insert SQL twice in quick
succession against the same business key (only possible via rapid manual testing on the same
calendar day, not a normal once-daily production run) produced a row with `EndDate` **before** its
own `StartDate` - the close-out `UPDATE` always set `EndDate = yesterday`, which is wrong if the
row being closed was itself only created earlier *today*. Fixed in `02_dimensions.sql` (all 4 SCD2
dims) with `EndDate = CASE WHEN StartDate > yesterday THEN StartDate ELSE yesterday END` - falling
back to `StartDate` itself (a valid single-day-active record) when that's more recent than
yesterday. Reproduced the exact failure live against `gold_wh`, confirmed the fix resolves it
(`EndDate` now correctly equals `StartDate` instead of preceding it), test rows deleted afterward,
then redeployed the corrected notebook and re-verified `EndDate < StartDate` count = 0 across all
4 SCD2 tables.

### Phase 6 detail - Gold semantic model built natively via TMDL + Fabric REST API

**"Blu Gold Semantic Model"** (item id `b0ffc72c-a076-4974-a70e-9b3026ae720a`, renamed from "Tesca
Gold Semantic Model" - see "Tesca -> Blu rename" note below) is a Direct Lake
semantic model built directly against `gold_wh` - no external script moves or transforms data
(consistent with the standing rule); the model definition itself was authored as TMDL text files
and deployed via the Fabric REST API's `POST .../semanticModels` endpoint (`definition.format`
inferred from file extensions, no explicit `format: TMDL` needed in the body).

**Connection mechanism confirmed correct before building anything**: `gold_wh`'s Delta tables were
verified live to be addressable via the same OneLake ABFS path pattern as a Lakehouse
(`https://onelake.dfs.fabric.microsoft.com/<workspaceId>/<warehouseId>`), so the model's shared
expression (`definition/expressions.tmdl`) uses `AzureStorage.DataLake(...)` pointing at that path
- the same "Direct Lake on OneLake" mechanism Fabric itself uses, not `Sql.Database` and not an
external connection string.

**Model contents**: all 12 `Dim.*` tables and all 5 `Fact.*` tables, each as a `mode: directLake`
partition (`entityName`/`schemaName` pointing at the real Gold table). 37 relationships - exactly
one **active** relationship per Fact-to-Dim pair (the "primary" business role, e.g.
`TransactionDateSK` for the sale/purchase date), every other date/time role (Order/Delivery/Ship
date and hour) is `isActive: false` to avoid ambiguous filter propagation, per standard star-schema
practice. `Dim.Date` is marked `dataCategory: Time` for DAX time-intelligence functions
(`SAMEPERIODLASTYEAR`, `DATEADD`). All technical/FK columns are hidden; only business-friendly
renamed columns are exposed (e.g. `Dim.Store.StoreName` -> `Store[Store Name]`).

**Measures cover all 13 analytic requirements** (traceability, not exhaustive): `Total Sales
Revenue`/`Sales With Promotion` (Req 1), `Avg Products Per Basket` (Req 2), `Device Replacements`
= version-row-count minus distinct-channel-count on `Dim.POSChannel` (Req 3), `Total Purchase
Quantity` sliced by Vendor x Store x Product (Req 4), `Vendor Info Changes` on `Dim.Vendor` (Req 5),
`Total Sales Revenue` sliceable by `Dim.Product`'s SCD2 version rows (Req 6/8), `Avg Delivery Days`
via `LOOKUPVALUE` against `Dim.Date` for both `OrderDateSK`/`DeliveryDateSK` rather than relying on
the inactive relationships (Req 9 - simpler and avoids any `USERELATIONSHIP` ambiguity), sales
sliced by `Dim.Time.PeriodOfDay` (Req 10), `Misconduct Count`/`Absence Count` (Req 11/12), and for
Req 13: `Marginal Revenue`, `Marginal Production Cost`, `Gross Profit`, `Profit Margin %`, and
`Revenue`/`Cost` YoY/QoQ/MoM measures using `SAMEPERIODLASTYEAR`/`DATEADD`. The logistics
"shortest distance vendor" sub-part of Req 13 remains explicitly out of scope (no geocoding data
in any source system, flagged since Phase 1). `Total Overtime Hours` (via `LOOKUPVALUE` against
`Dim.Time` for both start/end hour) is sliceable by `Dim.Employee[Marital Status]`'s SCD2 versions
for Req 7 - this **only works at all** because of the Gold Dim architecture correction above; the
original full-rebuild-every-run design could never have supported Req 3/5/6/7.

**Two real issues found and fixed while building, not guessed around**:
1. A first deploy attempt failed with a TMDL parse error (`isDateTable` is not a valid bare
   keyword in this context) - fixed by using `dataCategory: Time` instead, the correct TOM/TMDL
   property for marking a date table. Every other part of the 22-file definition (all columns,
   measures, relationships, partitions) parsed successfully on that same first attempt, confirming
   the overall TMDL structure was right before this one keyword fix.
2. A freshly-deployed Direct Lake model showed a caution icon on every table in the portal
   ("DAX queries may fall back to DirectQuery... try refreshing the semantic model") - this is the
   standard "not yet framed" state for a brand-new Direct Lake model, not a real defect. Fixed by
   triggering a refresh via the classic Power BI REST API
   (`POST .../groups/{workspaceId}/datasets/{modelId}/refreshes`) - confirmed via the refresh
   history that `refreshType` was exactly `DirectLakeFraming` and completed in under a second;
   caution icons confirmed gone afterward by the user in the portal.

**A verification gap, honestly unresolved, not worked around**: the Fabric "Execute DAX Queries"
REST API (`POST .../datasets/{id}/executeQueries`, resource scope
`https://analysis.windows.net/powerbi/api`) consistently returns 401 for the
`Tesca-Fabric-Automation` service principal, even after the user enabled the tenant setting
("Dataset Execute Queries REST API") and even though the *refresh* API on the same dataset with
the same token works fine (202 Accepted, completed successfully) - proving this isn't a blanket
auth failure, just something specific to that one endpoint (likely the tenant setting needs a
narrower "apply to" scope that includes this SP specifically, or longer propagation time than
tested). Per the "stop after 1-2 failed attempts" rule, this was not endlessly retried. Model
health was instead confirmed via the portal directly (caution icons present pre-refresh, confirmed
gone post-refresh by the user) - a real, if less automated, verification.

### Phase 6 detail - department reports built via hand-authored PBIR + Fabric REST API

**Explicit user decision on approach**: Microsoft's own `powerbi-report-authoring` skill mandates a
local npm CLI (`@microsoft/powerbi-report-authoring-cli`) for validation plus a Power BI Desktop
bridge CLI for reload/screenshot verification, and explicitly says "hand-authored JSON is not
recommended." Neither tool is usable in this environment (no admin rights, no Desktop GUI, no
desktop-automation connection). This tradeoff was surfaced explicitly - the user chose to proceed
with hand-authored PBIR JSON deployed directly via the raw Fabric REST API anyway, accepting that
there is no validation step and no way to see the rendered layout until opened in the portal.

**"Blu Department Reports"** (item id `37d7e649-5994-4d94-a59d-6d832f1400ba`, renamed from "Tesca
Department Reports", source in `reports/Blu Department Reports/`, generator
`reports/generate_department_reports.py`, deploy `reports/deploy_department_reports.py`) - one
Report item, 3 pages (Sales, Purchasing, HR), bound to "Blu Gold Semantic Model" via
`definition.pbir`'s `datasetReference.byConnection` (connection
string `semanticmodelid=<id>`, not a local `byPath` reference, since the model lives in the same
workspace as a separate item). Each page has 4 KPI card visuals across the top plus 1-2
table/column-chart visuals below, all bound to real measures/columns from the semantic model (e.g.
Sales page: `Total Sales Revenue`, `Total Sales Quantity`, `Sales Transaction Count`, `Avg Products
Per Basket` cards + a Product-revenue column chart + a Store table).

**Real PBIR schema/format issues found and fixed by iterating on the API's own validation errors**
(each fast - a REST call, not a notebook run - so unlike the Gold notebook debugging, this was
cheap to iterate on directly rather than needing local pre-testing): the exact required schema
folder/version for each part type is NOT reliably guessable from partial doc examples and had to be
confirmed against the authoritative `microsoft/json-schemas` GitHub repo directory listing
(`fabric/item/report/definition/<partType>/<version>/schema.json`) for each part:
- `version.json` needed the `versionMetadata` schema folder (not `version` as one reference implied),
  version `1.0.0` - confirmed live by listing the repo's actual subfolders, not guessed.
- `pages.json` needed the `pagesMetadata` schema folder, version `1.1.0`, and does **not** accept an
  `activePage` property (schema rejects it as an unrecognized additional property) - only
  `pageOrder`.
- `report.json` requires a `themeCollection.baseTheme` object with `reportVersionAtImport` as a
  **nested object** (`{visual, report, page}` version strings), not a plain version string - a
  first attempt with a flat string was rejected by the schema.
- `page.json`/`visualContainer` schemas use version `2.0.0` (verified against the official
  Microsoft Learn report-definition article's own examples, not the community skill doc's `2.1.0`/
  `2.9.0`, which turned out to be for a different/newer format revision).
Every fix above came from a specific, actionable error message returned synchronously by the
Fabric import API (`Report_Import_FailedToImportReport` with a precise property/path/line) - a much
faster feedback loop than the opaque Spark session failures hit during the Gold notebook work.

**What was NOT verified, honestly**: no visual rendering/layout check was possible (no Desktop, no
screenshot tool connected to the actual rendered report). The deployed report is confirmed
structurally valid (Fabric's own import validation accepted it) and every field/measure/table
reference matches a real object in the deployed semantic model by name, but whether the pages
*look* right (spacing, overlap, readability) has not been confirmed - ask the user to open it in
the portal and report back if anything needs visual adjustment.

## Key existing assets (do not overwrite)

- `Tesca Grocery Store Business Requirements.pdf` - source of the 13 numbered analytic requirements.
- `Tesca Bus Matrix.xlsx`, `Source to Target Mapping - Fact.xlsx`, `Source to Target Mapping- Dimension.xlsx`
  - **original drafts, never modify.** Corrected versions are saved alongside as `* - REVIEWED v2.xlsx`.
- `HR data files/` - raw CSV extracts (Overtime, Absence, Misconduct + 3 small lookup files). Treat as
  read-only Bronze source material.
- `TescaOLTP.bak` - already restored to the local SQL Server instance as `Tesca_ProjOLTP` (localhost,
  default instance). Do not restore again unless explicitly asked - this is the live Bronze source.

## Pre-existing local SQL Server databases (discovered during Phase 2, localhost default instance)

- `Tesca_ProjOLTP` - the restored OLTP source. Use as Bronze source; read-only access only via the
  scoped `svc_tesca_fabric_reader` login (see `.env.example`), never the DBA admin credential.
- `Tesca_ProjEdw`, `Tesca_ProjStaging`, `Tesca_ProjControl` - an earlier (pre-Fabric) build attempt at
  the classic on-prem version of this same project. **Read-only reference material:**
  - `Tesca_ProjEdw` is used as a reconciliation baseline when validating the new Fabric Gold layer -
    but it is **incomplete**, not a full OLTP mirror: `Edw.SalesTransaction` has 989,275 rows vs.
    OLTP's 1,100,500 (~10% short), `Edw.PurchaseTransaction` 200,394 vs. 221,000 (~9% short). The
    legacy incremental loads only ever added a trickle after an incomplete initial load and never
    caught up (confirmed via `Control.Metrics`). Use it to validate transformation *logic*, not for
    row-count parity. Also `Edw.Store` has 831 rows vs. OLTP's 830 - unexplained, unverified.
  - `Tesca_ProjControl.Control.Anomalies` (2.96M rows) is real logged data-quality evidence: 100% of
    it is `PackageID 27 (EDWSalesTransaction.dtsx)` / `AttributeName='Promotion'` - SalesTransaction
    rows whose PromotionID doesn't resolve against the Promotion dimension. Silver must route
    unresolved PromotionID to an unknown-member surrogate rather than dropping/erroring.
  - Do not modify these three databases.
- `HR data files/misconduct_trans.csv` has 48,576 fully blank rows (~4.6%) - filter during ingestion.
  `OvertimeData.csv` mixes `/` and `-` date separators (both day-first) - normalize during ingestion.
  All HR CSVs and the OLTP Sales/Purchase dates already span 2017 through ~2026-12-31/2027 - no date
  shifting is needed for demo freshness.

## Fabric/Azure/GitHub environment (Phase 2 complete)

- Fabric workspace `Blu Analytics` (renamed from `Tesca Analytics`, id
  `3b611871-73f7-4f53-9f86-ff01a7469f86`) on the Fabric Trial
  capacity (SKU FTL64) - Premium Per User capacity was available too but doesn't support the full
  Fabric engineering experience (Lakehouse/Warehouse/pipelines), so Trial was used instead.
- Entra ID app/service principal `Tesca-Fabric-Automation` (client ID `346722e7-60cc-42b6-ba84-bc779fc8e996`,
  tenant `9b73572f-1f7e-4a03-8e15-3833db416f0c`), added as Contributor on the workspace. The
  "Service principals can use Fabric APIs" tenant setting is enabled, so this SP can authenticate on
  its own (client credentials flow) - delegated user auth (`az login`) also still works as a fallback.
  Two user accounts exist in this tenant: `mo.falz@Dee3214.onmicrosoft.com` (used throughout for
  Fabric/az login; tenant-level access but **no Azure subscription**) and
  `DANIELFALANA@Dee3214.onmicrosoft.com` (the user says this is the tenant admin account - not yet
  verified to have an Azure subscription either; a device-code login to check was started but never
  completed/confirmed).
- On-premises Data Gateway registered as `Dee` (standard/OnPremises mode, id
  `de04b6cb-5297-4211-87a7-adcca83366ff`) - installed and registered, service runs, but see the
  "Phase 3 detail" note above: it has an unresolved data-movement connectivity error, so Bronze was
  loaded by bypassing it. A second gateway (`OnPremisesPersonal` mode) also exists on this tenant
  but was never usable for Fabric Data Pipelines regardless - don't use it.
- `OLTP Connection` (id `240d70ac-287b-4803-9352-885e9318c431`) - the gateway-based SQL Server
  connection to `Tesca_ProjOLTP`, created via the portal. Works for credential validation but not
  for actual query/data-movement traffic (same gateway issue). Kept in case the gateway issue gets
  fixed later.
- GitHub repo `https://github.com/Danielfalana/tesca-fabric-medallion` (private), connected to the
  Fabric workspace's Git integration on branch `main`. Local git remote uses a fine-grained PAT scoped
  to this repo's Contents (read/write), stored in `.git/config`, expires 2026-09-02 - regenerate and
  reconnect (both local git remote and Fabric Git integration) before then.
- All of the above IDs/secrets are in `.env` (git-ignored) - see `.env.example` for the key names.
  `.env` also now has `FABRIC_BRONZE_LAKEHOUSE_ID`, `FABRIC_SILVER_LAKEHOUSE_ID`,
  `FABRIC_GOLD_WAREHOUSE_ID`, and `FABRIC_OLTP_CONNECTION_ID`.
- `scripts/fabric_create_item.py` - generic Fabric item creator (service principal client-credentials
  auth), used to create `silver_lh` and `gold_wh`.
- `scripts/gold_sql.py` - shared T-SQL connection/execution helper for `gold_wh` (service principal,
  `https://database.windows.net/.default` token via `pyodbc`'s `SQL_COPT_SS_ACCESS_TOKEN`). See
  Phase 5 detail for the Fabric Warehouse T-SQL gotchas found while building against it.

## Rules

### Project-specific
- Never write passwords, connection strings, tenant IDs, or client secrets into any file in this repo.
  Use `.env` (git-ignored); reference `.env.example` for the expected keys. Never echo a secret value
  back in chat/logs even when the user pastes one directly - write it straight to `.env` and redact
  it in any terminal output you show.
- Never overwrite the original business-requirements PDF, Bus Matrix, or STTM workbooks. Reviewed/
  corrected versions get a new filename (`- REVIEWED v2` or incrementing).
- SQL Server access for pipelines/automation uses the scoped read-only login, not the full-admin
  credential the DBA granted for manual DBA work.
- Fabric Warehouse does not enforce PK/FK constraints (trusted/documentation-only) - referential
  integrity must be enforced in load logic, not the constraint declaration.
- Corrected dimensional model (see plan file Section 1 for full findings):
  - POS Channel, Vendor, and Employee.MaritalStatus are SCD Type 2 (drafts had them as SCD Type 1,
    which contradicted the requirements that need their change history).
  - Requirement 13's revenue/cost/trending metrics are semantic-model measures over the existing
    Sales_Fact/Purchase_Fact - no separate physical Financial_Fact table.
  - The "shortest distance vendor" part of Requirement 13 is blocked pending a geocoding enrichment
    step (no source system has vendor/store coordinates).
- Bronze Files land at `Files/<source_system>/<original_filename>` - flat, no date-partition folder,
  unless a load is genuinely recurring daily (then use a self-documenting `ingestion_date=YYYY-MM-DD/`
  Hive-style partition, never a bare date folder).
- **No external scripts for moving/transforming data unless there's a documented, real blocker**
  (explicit user instruction, given after Gold was initially built via a local `pyodbc` script with
  no actual justification for it - see Phase 5 detail). Bronze's direct-OneLake-write approach is
  the one standing exception, because the on-premises gateway has a genuine unresolved connectivity
  error - that's a real blocker, documented above. Silver and Gold have no such blocker (both source
  and target are already inside Fabric), so they run as native Fabric Notebooks, even when an
  external script would be faster to prototype/debug locally. Read-only verification queries from
  this machine (checking row counts, spot-checking data) are fine and expected - the rule is about
  where data gets built/moved, not where it gets checked.

### Operational (learned the hard way this session - apply generally, not just to this project)
- **Never run multiple large file/table transfers concurrently.** Two simultaneous large OneLake
  writes/uploads on this connection reliably time out; sequential works fine even for 30MB+ files or
  1M+ row tables (chunked). Explicit user instruction, treat as a hard rule.
- **Never hard-delete anything** - local files or cloud data (OneLake, etc.) - even with explicit
  user authorization. Move to Recycle Bin (local) or ask the user to delete it themselves (cloud, or
  when no recycle-bin equivalent exists). This is a standing policy, not a one-off.
- **`az` CLI output does not render via the Bash tool in this environment** (git-bash pty issue -
  commands silently return empty output even on success/failure). Always run `az login` and other
  interactive/output-sensitive `az` commands via the PowerShell tool, not Bash. Non-interactive `az`
  calls (e.g. `get-access-token` piped into a script) work fine via either.
- **Never guess download URLs.** A guessed direct-download link 404'd; the "official" aka.ms
  redirect resolved to an HTML interstitial page that `Invoke-WebRequest` couldn't follow (JS
  redirect). Use the actual browser tool to navigate real download pages and click the real button.
- **This session has no Windows admin rights.** `Restart-Service`, machine-wide MSI installs, and
  reading other service accounts' profile directories all fail with permission errors. Don't retry
  these - ask the user to do them directly (they have admin on their own machine).
- **When guessing an undocumented REST API schema, stop after 1-2 failed attempts** and pivot to the
  portal UI (or ask the user to do that one step) rather than continuing to guess blindly - this
  wastes many turns with no better odds of success.
- **Verify before recommending, especially after finding an error.** A date-format assumption
  (MM/DD/YYYY) with silently-swallowed parse exceptions produced a completely wrong "this file is
  stale" conclusion - re-verify data-quality findings with a robust parser before acting on them,
  and never silently swallow exceptions in a scanning/validation script - always count and surface
  them.
- **When a mapping/label looks wrong, check every correlated field before deciding which one is the
  actual error.** Twice this session, a "fix" edited the wrong column (Source System) when the real
  problem was a swapped/rotated Dimension Name label - the DDL content was the reliable signal, not
  the label next to it.
- **When diagnosing a persistent, reproducible error, rule out causes systematically** (network path,
  proxy, AV/firewall, clock skew, provider-side outage, propagation/timing) before concluding a root
  cause - and it's fine to end a diagnosis honestly inconclusive rather than guessing, then pivot to
  a working alternative instead of continuing to spin.
- **Confirm from every source reference - explicit standing user instruction.** A design document
  (STTM/Bus Matrix/plan file) describes target intent, not necessarily a complete/accurate inventory
  of the live system - it can be wrong or incomplete (see the 5-missing-lookup-tables gap and the
  Store.StateID conflict, both in Phase 4 detail). Before implementing or reporting a fact about a
  system's structure, verify it against the live source (query the actual schema, read the actual
  file) rather than trusting a document's completeness. If still ambiguous after checking, ask the
  user rather than picking an interpretation.

## Workflow gates

- Nothing gets built in Fabric/Azure without the corrected Bus Matrix + STTM being signed off first
  (done - see Phase 1).
- Destructive or hard-to-reverse actions (schema drops, credential creation, GitHub pushes, Azure
  resource creation, service restarts) get called out and confirmed before running, per standard
  operating rules.

## Workspace task flow (portal-only feature, no REST API)

The workspace has a Fabric **task flow** canvas named **"Tesca Medallion Pipeline"**, built from
Fabric's predefined "Medallion" task flow template (Get data -> Store data -> Prepare data ->
Store data -> Prepare data -> Store data -> Visualize/Analyze). This is a portal-UI-only feature -
there is no REST API to create or configure it, so it was built interactively via the Chrome
browser tool (with the user signing in - Claude never handles credentials) rather than
programmatically like the semantic model/report items above. Real workspace items are assigned to
each task (via each task's clip icon -> "Assign item to <task>" dialog, not drag-and-drop and not
the "+ New item" button, which creates a new item instead of attaching an existing one):
- **Bronze data** (Store data) -> `bronze_lh`
- **Initial process** (Prepare data) -> `silver_transform` notebook
- **Silver data** (Store data) -> `silver_lh`
- **Further transform** (Prepare data) -> `gold_transform` notebook
- **Golden data** (Store data) -> `gold_wh`
- **Data visualize** -> `Blu Gold Semantic Model` + `Blu Department Reports`
- **High-volume data ingest** (Get data) -> `_reference_bronze_load_oltp` notebook
- **Low-volume data ingest** (Get data) -> `_reference_bronze_load_files` notebook
- **ML serving** task is deliberately left unassigned - this project has no ML component.

**The two Get Data notebooks are reference-only, deliberately never run from Fabric** - explicit
user request: "just copy it [the script] to a notebook... anybody that wants to see the extraction
scripts can view it also in the taskflow." `notebooks/_reference_bronze_load_oltp.py` and
`notebooks/_reference_bronze_load_files.py` are verbatim copies of `scripts/bronze_load_oltp.py`/
`scripts/bronze_load_files.py`, each with a prominent top-of-file warning explaining they cannot
actually succeed if run inside Fabric: Fabric Notebooks execute on Fabric's own cloud Spark
compute, which has no network route to `Tesca_ProjOLTP` (a SQL Server instance on the developer's
local machine, reachable only as `localhost` from that machine - the on-premises gateway exists
specifically to bridge this and is the real, documented blocker) or to the local HR CSV files.
Deployed via `scripts/deploy_notebook_reference_only.py` (create/update only, deliberately never
calls the run-and-poll step that `deploy_and_run_notebook.py` uses for the real pipeline
notebooks) - re-run this if the underlying scripts change and the reference copies need to stay in
sync.

## "Tesca" -> "Blu" rename (portfolio branding) - partially complete

User is turning this project into a portfolio piece and asked for the fictional company name
changed from "Tesca" to "Blu" everywhere. This was done in two passes with deliberately different
risk tolerances, not a blind find-and-replace:

**Pass 1 (docs/code narrative only, fully done)**: every place "Tesca" appeared purely as
descriptive/narrative text (this file's title and overview, `README.md`, docstring headers in
`notebooks/silver_transform.py`/`gold_transform.py`/`scripts/shift_overtime_dates.py`, the email
subject lines in `scripts/deploy_nightly_pipeline.py`) was renamed to "Blu". Left untouched by
design: every literal identifier that names a real, already-existing resource - `Tesca_ProjOLTP`/
`Tesca_ProjEdw`/`Tesca_ProjStaging`/`Tesca_ProjControl` (live SQL Server databases), the
`svc_tesca_fabric_reader` login, `TescaOLTP.bak`, and the original protected source documents
(`Tesca Grocery Store Business Requirements.pdf`, `Tesca Bus Matrix.xlsx`, etc.) - renaming the
*text* describing a real resource without renaming the resource itself would just make the
documentation wrong, not stylistic.

**Pass 2 (live cloud resource renames, attempted, mixed result)** - user explicitly asked to also
rename the GitHub repo and Fabric cloud items. Result, each verified live rather than assumed:
- **Semantic model**: renamed live via `PATCH /items/{id}` to **"Blu Gold Semantic Model"** -
  succeeded, and the department reports' Direct Lake binding to it was re-verified afterward
  (`datasetReference.byConnection`'s `semanticmodelid=<guid>` is unaffected by a displayName
  change, and the connection string's "initial catalog" field re-resolved to the new name
  automatically on the next `getDefinition` call - confirmed live, not assumed). Local generator/
  deploy scripts and the `semantic_model/Blu Gold Semantic Model/` folder were renamed to match, so
  a future re-run of `deploy_gold_semantic_model.py` finds the existing item by its new name
  instead of creating a duplicate. The TMDL's internal `database BluGoldModel` identifier (was
  `TescaGoldModel`) was updated in the generator source for future regenerations only - the live
  model's deployed definition was NOT redeployed just for this cosmetic internal-identifier change,
  since that would mean touching a fully-verified, already-working Direct Lake model for something
  invisible to any user.
- **Department reports**: same treatment, renamed live to **"Blu Department Reports"**, local
  folder/scripts renamed to match.
- **GitHub repo name** (`tesca-fabric-medallion`): my own `PATCH` attempt was blocked (403
  `Resource not accessible by personal access token` - the fine-grained PAT in this repo's git
  remote is scoped to Contents (read/write) only, not Administration, which a repo rename
  requires), but the **user renamed it manually via GitHub settings** - confirmed live via API:
  now `Danielfalana/Blu-fabric-medallion`. The local git remote still points at the old URL (works
  fine indefinitely via GitHub's automatic redirect, but `git remote set-url origin
  https://<PAT>@github.com/Danielfalana/Blu-fabric-medallion.git` would point it at the real one -
  not done yet, this exact command was blocked by an auto-mode safety classifier as a config
  change and needs the user to run it or explicitly approve it).
- **Fabric workspace** ("Tesca Analytics"): my own `PATCH` attempt was blocked (403
  `InsufficientPrivileges` - the `Tesca-Fabric-Automation` service principal has Contributor role
  on the workspace, enough to manage items inside it but not enough to rename the workspace
  container itself, which needs Admin role), but the **user renamed it manually via Workspace
  settings** - confirmed live via API: now `Blu Analytics`.
- **Service principal** ("Tesca-Fabric-Automation") and its Entra App Registration: still blocked,
  not yet done by the user either (re-checked live via Graph API - still `Tesca-Fabric-Automation`).
  Confirmed via two real Graph API attempts (`PATCH /servicePrincipals/{id}` and a lookup on
  `/applications`), both `403 Authorization_RequestDenied` - this SP was only ever granted Fabric
  API access (`https://api.fabric.microsoft.com/.default` scope), never a Graph "manage
  applications" permission, so it cannot rename itself. This is a real, separate permission surface
  (Entra directory management) from Fabric workspace access, not a retry-able glitch. Needs the
  user or a tenant admin via the Entra portal (App registrations -> Tesca-Fabric-Automation ->
  rename), and note the SP's real appId (`346722e7-60cc-42b6-ba84-bc779fc8e996`) never changes even
  if its display name does, so no script/`.env` value needs updating if this is done later.
- **Task flow canvas title** ("Tesca Medallion Pipeline"): the canvas title itself was **renamed
  manually by the user** - confirmed live, now "Blu Medallion Pipeline" (my own attempt via
  browser automation failed to find a working click sequence, same general class of issue as the
  pipeline-canvas rendering problem noted in the "Workspace task flow" section above). Still
  outstanding: the task flow's separate **description** text (shown in the details panel below the
  title) still reads "Tesca Grocery Chain medallion pipeline... Tesca Gold Semantic Model...
  Tesca Department Reports" - this is a different field from the title and hasn't been touched by
  either the user or any successful automated attempt yet.

**Net effect**: the semantic model, reports, GitHub repo, Fabric workspace, and task flow title are
all fully rebranded and verified live. Only the service principal's display name and the task
flow's description text still say "Tesca" - the former needs a tenant admin via the Entra portal,
the latter is a quick manual edit in the task flow's details panel.

## Next steps (pick up here)

1. Ask the user to delete the old mis-named Bronze Files folders (`Files/hr_source/...`), the
   now-superseded `silver_lh_old` Lakehouse, the disposable `zzz_schema_test` Lakehouse, the
   leftover `dbo._Tally` table in `gold_wh`, the throwaway `_test_gold_connectivity` Notebook, the
   `_connectivity_test_result` table in `bronze_lh`, the one-time cleanup notebook
   `_fix_hr_fact_duplicates`, the one-time reset notebook `_reset_gold_for_scd2_migration`
   (kept as records of each fix, safe to remove once you've spot-checked Gold), and the disposable
   `TescaGoldModelTest` semantic model (a 1-table connectivity test that preceded the real "Tesca
   Gold Semantic Model") - all pending cleanup, not yet confirmed done.
2. Consider whether `gold_transform`'s ~16-minute runtime (vs. a few minutes for the old external
   script) matters enough to optimize - the slowdown is likely from `pyodbc`/token overhead inside
   the Spark driver rather than the SQL itself, not investigated further since correctness was the
   priority and every run completed successfully.
3. Ask the user to open "Blu Department Reports" in the portal and confirm the page layouts
   actually render correctly - this was never visually verified (see Phase 6 detail: no Power BI
   Desktop/CLI validation tooling available in this environment). Fix any layout/rendering issues
   found by editing `reports/generate_department_reports.py` and re-running
   `reports/deploy_department_reports.py` (idempotent - updates the existing item in place).
4. Phase 6 is done (semantic model + reports both built and deployed - see Phase 6 detail). Next
   real work is Phase 7 - Validation & handover (see plan file for detail): reconcile Gold vs.
   source row counts/aggregates, walk through all 13 requirements against the corrected Bus Matrix
   to confirm each has a concrete fact/dimension/measure path, and write runbook notes (refresh
   schedule, gateway dependency, credential rotation).
