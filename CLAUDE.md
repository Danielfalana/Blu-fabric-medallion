# Tesca Grocery Chain - Fabric Medallion Analytics Platform

Project instructions for Claude Code working in this repository. Full architecture/tool-connection/
implementation plan lives at `C:\Users\moyin\.claude\plans\purring-giggling-pnueli.md`.

## What this project is

Rebuilding the Tesca Grocery Chain analytics solution (830 stores, 74 states) as a Microsoft Fabric
Medallion architecture (Bronze/Silver/Gold/Consumption), replacing the drafted classic on-prem
EDW design (T-SQL staging -> EDW star schema -> SSAS -> Tableau/Power BI).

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
- On-premises Data Gateway registered as `Dee` (standard/OnPremises mode, id
  `de04b6cb-5297-4211-87a7-adcca83366ff`) - this is the one to use for Fabric pipeline connections to
  `Tesca_ProjOLTP`. A second gateway (`OnPremisesPersonal` mode) also exists on this tenant but is not
  usable for Fabric Data Pipelines - don't use it.
- GitHub repo `https://github.com/Danielfalana/tesca-fabric-medallion` (private), connected to the
  Fabric workspace's Git integration on branch `main`. Local git remote uses a fine-grained PAT scoped
  to this repo's Contents (read/write), stored in `.git/config`, expires 2026-09-02 - regenerate and
  reconnect (both local git remote and Fabric Git integration) before then.
- All of the above IDs/secrets are in `.env` (git-ignored) - see `.env.example` for the key names.

## Rules

- Never write passwords, connection strings, tenant IDs, or client secrets into any file in this repo.
  Use `.env` (git-ignored); reference `.env.example` for the expected keys.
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

## Workflow gates

- Nothing gets built in Fabric/Azure without the corrected Bus Matrix + STTM being signed off first.
- Destructive or hard-to-reverse actions (schema drops, credential creation, GitHub pushes, Azure
  resource creation) get called out and confirmed before running, per standard operating rules.
