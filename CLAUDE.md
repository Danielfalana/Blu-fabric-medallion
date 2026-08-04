# Tesca Grocery Chain - Fabric Medallion Analytics Platform

Project instructions for Claude Code working in this repository. Full architecture/tool-connection/
implementation plan lives at `C:\Users\moyin\.claude\plans\purring-giggling-pnueli.md`. Word-doc
narrative history (Phase 0-2) at `docs/Project Documentation - Tesca Fabric Build.docx`.

## What this project is

Rebuilding the Tesca Grocery Chain analytics solution (830 stores, 74 states) as a Microsoft Fabric
Medallion architecture (Bronze/Silver/Gold/Consumption), replacing the drafted classic on-prem
EDW design (T-SQL staging -> EDW star schema -> SSAS -> Tableau/Power BI). Also intended as a
portfolio piece demonstrating Fabric engineering skills.

## Current status (update this section as phases complete)

| Phase | Status |
|---|---|
| 0 - Local scaffolding | Done |
| 1 - Bus Matrix/STTM review | Done - 3 reviewed workbooks delivered, originals untouched |
| 2 - Fabric/Azure/GitHub environment | Done |
| 3 - Bronze layer build | **Done** - all 9 OLTP tables + 6 HR files loaded (see below) |
| 4 - Silver layer build | Not started - next up |
| 5 - Gold layer build | Not started |
| 6 - Consumption (semantic model + reports) | Not started |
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

- Fabric workspace `Tesca Analytics` (id `3b611871-73f7-4f53-9f86-ff01a7469f86`) on the Fabric Trial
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
  `.env` also now has `FABRIC_BRONZE_LAKEHOUSE_ID` and `FABRIC_OLTP_CONNECTION_ID`.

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

## Workflow gates

- Nothing gets built in Fabric/Azure without the corrected Bus Matrix + STTM being signed off first
  (done - see Phase 1).
- Destructive or hard-to-reverse actions (schema drops, credential creation, GitHub pushes, Azure
  resource creation, service restarts) get called out and confirmed before running, per standard
  operating rules.

## Next steps (pick up here)

1. Ask the user to delete the old mis-named Bronze Files folders (`Files/hr_source/...`).
2. Phase 4 - Silver layer build: `silver_wh` Warehouse, port the drafted staging T-SQL logic, apply
   the corrected HR source-file mappings and SCD types, handle the Promotion FK / blank-row findings.
   Given the gateway issue, figure out how Silver will actually run its transforms (Warehouse
   stored procs reading cross-item from `bronze_lh` should be fine - no gateway needed for
   Lakehouse-to-Warehouse, that's all inside Fabric).
3. Phase 5 - Gold layer build, Phase 6 - Consumption, Phase 7 - Validation (see plan file for detail
   on each).
