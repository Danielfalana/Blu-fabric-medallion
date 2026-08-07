# Blu Fabric Medallion: Built with an AI Coding Agent

**A Microsoft Fabric Medallion analytics platform, built end-to-end for a fictional 830-store grocery chain. I designed and orchestrated it using an AI coding agent (Claude Code), and every architectural decision, data-quality finding, and correction happened under my own review.**

This repo is both a working data platform and a record of how I built it: what broke, what I assumed wrong and had to fix, and what a human-in-the-loop workflow with an AI agent actually looks like on a project with real moving parts.

---

## The business problem

Blu is a 830-store, 74-state grocery chain with a drafted, never-built on-prem EDW design: OLTP into T-SQL staging, into an EDW star schema, into SSAS, out to Power BI and Tableau. The business had 13 numbered analytic requirements (sales and promotion performance, purchasing patterns, vendor reliability, POS hardware lifecycle, HR attendance/overtime/misconduct, profitability trending, and more) and two hand-drafted design documents: a **Bus Matrix** and a **Source-to-Target Mapping (STTM)**.

The goal was to rebuild the whole thing as a **Microsoft Fabric Medallion architecture** (Bronze into Silver into Gold into Consumption) instead of the classic on-prem stack, and to fix the draft design's defects along the way rather than faithfully reproduce them.

## Architecture

```mermaid
flowchart LR
    subgraph Source["Sources"]
        OLTP[("Tesca_ProjOLTP\n(SQL Server)")]
        HR[["HR CSV extracts\n(Overtime/Absence/Misconduct)"]]
    end

    subgraph Bronze["Bronze: bronze_lh"]
        BT["Raw Delta tables\n(1:1 OLTP copies)"]
        BF["Raw files\n(HR CSVs, byte-for-byte)"]
    end

    subgraph Silver["Silver: silver_lh"]
        ST["silver_transform notebook\nDQ rules, dedup, HR promotion to Delta"]
        DQ[("DQ_Log")]
    end

    subgraph Gold["Gold: gold_wh"]
        GT["gold_transform notebook\nSCD1 upsert + SCD2 version history"]
        DIM[("12 Dim tables")]
        FACT[("5 append-only Fact tables")]
    end

    subgraph Consumption["Consumption"]
        SM["Blu Gold Semantic Model\n(Direct Lake)"]
        RPT["Blu Department Reports\n(Sales / Purchasing / HR)"]
    end

    OLTP -->|direct OneLake write, bypasses broken gateway| BT
    HR -->|byte-for-byte upload| BF
    BT --> ST
    BF --> ST
    ST --> DQ
    ST --> GT
    GT --> DIM
    GT --> FACT
    DIM --> SM
    FACT --> SM
    SM --> RPT
```

A scheduled **Fabric Data Pipeline** runs `silver_transform` then `gold_transform` every night and emails me if either one fails. More on that in [Orchestration](#orchestration-nightly-automation) below.

## Why Bronze looks different from Silver and Gold

Everything downstream of Bronze runs natively inside Fabric: Notebooks calling Fabric's own APIs, Warehouses talking to Lakehouses over OneLake. Bronze doesn't, and that's a deliberate, documented exception, not an inconsistency I missed.

The on-premises Data Gateway that would let a cloud-hosted Fabric pipeline reach a SQL Server instance on my local machine has a persistent, unresolved relay-connectivity error. I never found the root cause, even after systematically ruling out proxy misconfiguration, antivirus SSL inspection, firewall rules, clock skew, and Azure-side outages. Rather than block the whole project on a local-network issue I couldn't fix, Bronze gets loaded by two local Python scripts ([`bronze_load_oltp.py`](scripts/bronze_load_oltp.py), [`bronze_load_files.py`](scripts/bronze_load_files.py)) that write directly to OneLake over its ADLS-compatible endpoint, bypassing the gateway entirely. I also deployed read-only, verbatim copies of both scripts as Fabric Notebooks that are never actually run, purely so the extraction logic is visible from inside the workspace.

Every other layer runs natively in Fabric, because there's no equivalent blocker once the data is already sitting in OneLake. More on that under [Standing rules](#standing-rules-this-project-enforced) below.

## Layer by layer

### Bronze: raw, unmodified landing
- Nine OLTP tables plus five normalized lookup tables (`City`, `State`, `Department`, `PromotionType`, `MaritalStatus`) that never appeared as their own row in the STTM but exist in the live schema. I only found those by querying `INFORMATION_SCHEMA.TABLES` directly instead of trusting the design document.
- Six HR CSV files uploaded byte-for-byte to the Lakehouse Files area.
- Large tables (the 1.1M-plus row `SalesTransaction`) get written in 150K-row chunks, because a single-shot write of the full table reliably timed out.

### Silver: one Fabric Notebook, not a Warehouse
I'd originally planned this as a Warehouse, porting over the drafted T-SQL staging logic. I changed it because a Lakehouse's SQL analytics endpoint is **read-only**, and the raw HR files live in Bronze's Files area, not as Delta tables, so no T-SQL engine can read a CSV anyway. The whole Silver transform (`Retail`/`Hr` schemas, cleaning, dedup, DQ logging) runs in one PySpark notebook: [`notebooks/silver_transform.py`](notebooks/silver_transform.py).

Real data-quality findings, each one checked against the live data before I acted on it, not assumed:
- `Store.StateID` disagrees with the city-derived state for 86 of 830 rows. I traced it to synthetic-data city-name collisions (Birmingham, UK vs. Birmingham, Alabama, for instance) and resolved it by trusting the city-derived join, logging the conflict instead of silently picking a side.
- `absent_data.csv` had 143K duplicate keys, `misconduct_trans.csv` had 131K duplicate keys and 48K blank rows, and `hr_misconduct.csv` had 5 exact duplicate rows. All deduped, with the counts logged to a `DQ_Log` table modeled on the legacy system's own anomaly-tracking table.
- `OvertimeData.csv` and `absent_data.csv` both mix `/` and `-` date separators, which I normalized before parsing.
- The legacy system's own anomaly log showed 2.96M historical `PromotionID` mismatches, so I kept a defensive unknown-member routing rule in Silver even though a live check found zero current mismatches.

### Gold: a real dimensional warehouse, not a rebuild-every-run script
This is the layer with the most course-correction, and it's worth being honest about the wrong turn I took.

**First pass, and it was wrong:** Gold's dimensions were fully dropped and rebuilt every run, using `IDENTITY`-based surrogate keys. It looked reasonable in isolation, but it rested on a misapplied assumption. The fix came from an explicit correction I got partway through: *"Gold is not meant to be dropped and created again. Only the silver layer is meant to be truncated, not dropped."*

**The corrected design:**
- Every table gets created **once** and never dropped again.
- SCD Type 1 dimensions (Store, Promotion, Customer, and others) use a real UPSERT: updated in place, with `SK = business key`.
- SCD Type 2 dimensions (Product, POS Channel, Vendor, Employee) keep **real version history**. A changed row closes out with a real `EndDate`, and a new version gets inserted with `EndDate = NULL`, not a `9999-12-31` sentinel. That's what actually makes requirements like "POS device replacement frequency" and "impact of marital-status changes on overtime" answerable.
- Fact tables are **append-only**, joined to SCD2 dimensions with effective-dated, NULL-aware conditions (`event_date >= StartDate AND (EndDate IS NULL OR event_date <= EndDate)`).
- Bronze into Silver into Gold for fact tables is **incremental**: Silver only reprocesses rows not yet reflected in Gold, checked with a live anti-join against Gold, so a nightly run naturally catches up after a missed day instead of needing a separate backfill.
- I ran one historical clean reset, with sign-off, since everything up to that point was test and build-phase churn anyway. Gold hasn't been dropped since.

A live round-trip test later turned up a genuine edge case: closing out a second same-day change could produce an `EndDate` earlier than its own `StartDate`. I reproduced it live against the warehouse, fixed it with a bounding `CASE` expression, and re-verified before moving on.

The DDL and transform logic live in [`sql/gold/`](sql/gold) and get executed by [`notebooks/gold_transform.py`](notebooks/gold_transform.py), running as a native Fabric Notebook using its own execution identity to mint a Warehouse token, with no embedded secret. Not an external script, per the [standing rule](#standing-rules-this-project-enforced) below.

### Consumption: Direct Lake semantic model and department reports
- **Blu Gold Semantic Model**: 12 dimensions and 5 facts, Direct Lake mode straight over `gold_wh`'s OneLake files, so no import and no DirectQuery. It has 37 relationships (one active per Fact-to-Dim role, the rest inactive to avoid ambiguous filter propagation) and about 25 DAX measures, each one traced back to one of the 13 business requirements. I authored it as raw TMDL text files and deployed it via the Fabric REST API.
- **Blu Department Reports**: Sales, Purchasing, and HR pages, hand-authored as PBIR JSON and deployed via the REST API. The officially recommended tooling (`powerbi-report-authoring-cli` plus a Power BI Desktop bridge) needs admin rights and a desktop GUI that weren't available in this environment. I surfaced that tradeoff and chose the hand-authored path deliberately, not as a workaround nobody noticed.

### Orchestration: nightly automation
A native **Fabric Data Pipeline** (`Nightly Silver-Gold Refresh`) chains `silver_transform` into `gold_transform` and runs every day at 1:00 AM through Fabric's Job Scheduler API. It's a real cloud-native trigger, independent of whether any particular machine is switched on. Success and failure route through a native Office 365 Outlook pipeline activity, which by Microsoft's own design requires a delegated user OAuth sign-in, not a service principal. That's a real platform constraint, not a design choice I made.

Bronze is intentionally left out of the nightly schedule. It's a one-time historical load (the dataset already spans 2017 to 2027), not a daily trickle from a live source, so running it every night wouldn't actually accomplish anything.

## Standing rules this project enforced

A few rules got established the hard way, and I applied them consistently for the rest of the build:

1. **Confirm against the live system, not the design document.** The STTM and Bus Matrix describe intent, not a guaranteed-complete inventory. I only found the missing lookup tables and the `Store.StateID` conflict by querying live data.
2. **Nothing outside Fabric moves or transforms data without a documented, real blocker.** Bronze's gateway failure is that blocker. Silver and Gold don't have one, so they run as native Fabric Notebooks even where prototyping locally would have been faster.
3. **Never hard-delete anything, cloud or local.** Superseded items get flagged for me to remove myself, not deleted on the spot.
4. **Verify, don't trust a "Completed" status.** I re-checked row counts, NULL-key checks, and idempotency live after nearly every build step in this repo. Several real bugs, like doubled HR fact rows, a `re.sub` that silently corrupted a generated notebook, and an `EndDate` ordering bug, were only ever caught this way.

## Tech stack

| Layer | Technology |
|---|---|
| Source | SQL Server (OLTP), CSV extracts |
| Bronze / Silver | Fabric Lakehouse (Delta Lake), PySpark notebooks |
| Gold | Fabric Warehouse (T-SQL), native Fabric Notebook orchestration |
| Consumption | Power BI Direct Lake semantic model (TMDL), Power BI Reports (PBIR) |
| Orchestration | Fabric Data Pipelines, Fabric Job Scheduler API |
| Automation / IaC | Python, Fabric REST API, service-principal and notebook-native auth |
| Built with | [Claude Code](https://claude.com/claude-code) (AI coding agent), every architectural decision reviewed by me |

## Repo structure

```
scripts/            Bronze loaders, Fabric item/notebook deployment helpers, one-off fixes
notebooks/           silver_transform.py, gold_transform.py, and reference-only/one-time notebooks
sql/gold/            Gold DDL and SCD1/SCD2 transform SQL (source of truth for gold_transform.py)
semantic_model/       TMDL definition + generator/deploy scripts for the Direct Lake model
reports/               PBIR definition + generator/deploy scripts for the department reports
docs/                  Narrative project documentation
CLAUDE.md              Full build log: every decision, bug, and correction, in order
```

`CLAUDE.md` is the detailed engineering log this README summarizes. It's where the full reasoning behind every decision above actually lives, written as the project happened rather than pieced back together afterward.

## Status

| Phase | Status |
|---|---|
| Requirements and design review (Bus Matrix / STTM correction) | Done |
| Environment setup (Fabric workspace, service principal, Git integration) | Done |
| Bronze | Done |
| Silver | Done |
| Gold (SCD1/SCD2, incremental, append-only) | Done |
| Consumption (semantic model + reports) | Done |
| Nightly orchestration | Done |
| Validation and handover | In progress |
