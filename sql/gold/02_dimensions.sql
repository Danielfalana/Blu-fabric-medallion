-- Gold dimension tables under the Dim schema, built from silver_lh via cross-database
-- query (verified live: gold_wh can read silver_lh.<schema>.<table> directly, no
-- gateway involved). Table names drop the redundant "Dim" prefix since the schema
-- already says that (Dim.Store, not Dim.DimStore).
--
-- STANDING RULE (explicit user correction, superseding the original Phase 5 design):
-- Gold is never dropped and recreated - only Silver gets truncated before its own
-- reload. Every Gold table here is created ONCE (IF OBJECT_ID(...) IS NULL) and from
-- then on only ever UPDATEd/INSERTed into. The original version of this file used
-- DROP TABLE + CREATE + full INSERT every run, which was wrong: it silently discarded
-- any SCD2 history the moment it started accumulating. Fixed before any real history
-- had built up (this project's own build/test runs so far were reset once, on the
-- user's explicit "one-time clean reset" decision, to lay down this corrected design).
--
-- SCD Type 1 dims (Store, Promotion, Customer, AbsentCategory, Decision, Misconduct):
-- exactly one row per business key, ever. Each run UPDATEs that row's attributes in
-- place (only touching rows that actually changed, so LastAdjusted stays meaningful),
-- then INSERTs any business key not yet present. Surrogate key = business key
-- directly (StoreSK = StoreID, etc.) - stable forever since there's only one version.
--
-- SCD Type 2 dims (Product; POSChannel on DeviceModel/SerialNo only; Vendor on
-- everything except VendorID/VendorNo; Employee whole-row per the existing
-- simplification decision) now accumulate REAL history: when tracked attributes
-- change, the current active row is closed out (EndDate = yesterday, Active = 0) and
-- a new active row is inserted (EndDate = NULL - open-ended, not a sentinel date -
-- Active = 1). StartDate for that new row is today ONLY when it's replacing a
-- just-closed version - a business key's TRUE first-ever version gets
-- StartDate = '2017-01-01' (the real earliest business date across every Silver
-- fact table, confirmed live - not an arbitrary epoch), otherwise every historical
-- Fact row dated before today would fail the effective-dated join in 03_facts.sql
-- and resolve to a NULL surrogate key. Tested live against gold_wh by simulating a
-- POS device reassignment on ChannelID 1 before rolling this out: confirmed the old
-- version correctly gets a real bounded EndDate and Active=0, and the new version
-- gets StartDate=today/EndDate=NULL/Active=1 - exactly what Requirement 3 (POS
-- device replacement frequency) needs. Test row deleted afterward, not real data.
-- This is what actually makes Requirements 3 (POS device replacement frequency), 5
-- (vendor info change impact), 6 (product rebranding effect on sales), and 7 (marital
-- status change effect on overtime) answerable - the previous full-rebuild-every-run
-- design could never have supported them, since it kept only ever one row per key.
--
-- Surrogate key scheme for SCD2 dims: SK = BusinessKey * 10000 + VersionNumber
-- (version 1, 2, 3, ...). Not IDENTITY: Fabric Warehouse's IDENTITY columns can't
-- take a custom SEED (verified live, Phase 5), and these tables already have rows
-- keyed 1..N from the deterministic-SK era - a plain IDENTITY starting at 1 would
-- collide with existing business-key values. The arithmetic scheme is deterministic,
-- collision-free (up to 9999 versions per key, far more than will ever occur), and
-- needs no IDENTITY at all. Facts join to these dims with an effective-dated
-- condition (TransactionDate BETWEEN StartDate AND EndDate in 03_facts.sql) so a
-- transaction always resolves to whichever dimension version was active when it
-- happened, not just whatever is active today.
--
-- Another real Fabric Warehouse T-SQL gotcha found and fixed by direct live testing
-- (error 8124, "Multiple columns are specified in an aggregated expression containing
-- an outer reference"): the next-version lookup in each SCD2 INSERT must NOT combine
-- the outer-referenced business key column with the local aggregated column inside
-- the same MAX(...) call - e.g. MAX(dd.ProductSK - s.ProductID * 10000) fails, but
-- MAX(dd.ProductSK) - s.ProductID * 10000 (aggregate purely local, subtract the outer
-- reference outside the aggregate) works. Confirmed live via a direct pyodbc test
-- against gold_wh before redeploying the notebook.

-- ============================== SCD TYPE 1 DIMS ==============================

IF OBJECT_ID('Dim.Store') IS NULL
CREATE TABLE Dim.Store (
    StoreSK BIGINT NOT NULL,
    StoreID INT NOT NULL,
    StoreName VARCHAR(50),
    StreetAddress VARCHAR(250),
    CityName VARCHAR(50),
    [State] VARCHAR(50),
    LastAdjusted DATETIME2(6)
);
--BATCH--
UPDATE d
SET d.StoreName = s.StoreName, d.StreetAddress = s.StreetAddress,
    d.CityName = s.CityName, d.[State] = s.[State], d.LastAdjusted = SYSUTCDATETIME()
FROM Dim.Store d
JOIN silver_lh.Retail.Store s ON s.StoreID = d.StoreID
WHERE ISNULL(d.StoreName,'') <> ISNULL(s.StoreName,'')
   OR ISNULL(d.StreetAddress,'') <> ISNULL(s.StreetAddress,'')
   OR ISNULL(d.CityName,'') <> ISNULL(s.CityName,'')
   OR ISNULL(d.[State],'') <> ISNULL(s.[State],'');
--BATCH--
INSERT INTO Dim.Store (StoreSK, StoreID, StoreName, StreetAddress, CityName, [State], LastAdjusted)
SELECT s.StoreID, s.StoreID, s.StoreName, s.StreetAddress, s.CityName, s.[State], SYSUTCDATETIME()
FROM silver_lh.Retail.Store s
WHERE NOT EXISTS (SELECT 1 FROM Dim.Store d WHERE d.StoreID = s.StoreID);
--BATCH--
IF OBJECT_ID('Dim.Promotion') IS NULL
CREATE TABLE Dim.Promotion (
    PromotionSK BIGINT NOT NULL,
    PromotionID INT NOT NULL,
    PromoStartDate DATE,
    PromoEndDate DATE,
    Promotion VARCHAR(50),
    DiscountPercent FLOAT,
    LastAdjusted DATETIME2(6)
);
--BATCH--
UPDATE d
SET d.PromoStartDate = s.StartDate, d.PromoEndDate = s.EndDate,
    d.Promotion = s.Promotion, d.DiscountPercent = s.DiscountPercent, d.LastAdjusted = SYSUTCDATETIME()
FROM Dim.Promotion d
JOIN silver_lh.Retail.Promotion s ON s.PromotionID = d.PromotionID
WHERE ISNULL(d.PromoStartDate,'1900-01-01') <> ISNULL(s.StartDate,'1900-01-01')
   OR ISNULL(d.PromoEndDate,'1900-01-01') <> ISNULL(s.EndDate,'1900-01-01')
   OR ISNULL(d.Promotion,'') <> ISNULL(s.Promotion,'')
   OR ISNULL(d.DiscountPercent,-1) <> ISNULL(s.DiscountPercent,-1);
--BATCH--
INSERT INTO Dim.Promotion (PromotionSK, PromotionID, PromoStartDate, PromoEndDate, Promotion, DiscountPercent, LastAdjusted)
SELECT s.PromotionID, s.PromotionID, s.StartDate, s.EndDate, s.Promotion, s.DiscountPercent, SYSUTCDATETIME()
FROM silver_lh.Retail.Promotion s
WHERE NOT EXISTS (SELECT 1 FROM Dim.Promotion d WHERE d.PromotionID = s.PromotionID);
--BATCH--
IF OBJECT_ID('Dim.Customer') IS NULL
CREATE TABLE Dim.Customer (
    CustomerSK BIGINT NOT NULL,
    CustomerID INT NOT NULL,
    FullName VARCHAR(250),
    CustomerAddress VARCHAR(50),
    CityName VARCHAR(50),
    [State] VARCHAR(50),
    LastAdjusted DATETIME2(6)
);
--BATCH--
UPDATE d
SET d.FullName = s.FullName, d.CustomerAddress = s.CustomerAddress,
    d.CityName = s.CityName, d.[State] = s.[State], d.LastAdjusted = SYSUTCDATETIME()
FROM Dim.Customer d
JOIN silver_lh.Retail.Customer s ON s.CustomerID = d.CustomerID
WHERE ISNULL(d.FullName,'') <> ISNULL(s.FullName,'')
   OR ISNULL(d.CustomerAddress,'') <> ISNULL(s.CustomerAddress,'')
   OR ISNULL(d.CityName,'') <> ISNULL(s.CityName,'')
   OR ISNULL(d.[State],'') <> ISNULL(s.[State],'');
--BATCH--
INSERT INTO Dim.Customer (CustomerSK, CustomerID, FullName, CustomerAddress, CityName, [State], LastAdjusted)
SELECT s.CustomerID, s.CustomerID, s.FullName, s.CustomerAddress, s.CityName, s.[State], SYSUTCDATETIME()
FROM silver_lh.Retail.Customer s
WHERE NOT EXISTS (SELECT 1 FROM Dim.Customer d WHERE d.CustomerID = s.CustomerID);
--BATCH--
IF OBJECT_ID('Dim.AbsentCategory') IS NULL
CREATE TABLE Dim.AbsentCategory (
    Absent_CategorySK BIGINT NOT NULL,
    Absent_CategoryID INT NOT NULL,
    Absent_Category VARCHAR(50),
    LastAdjusted DATETIME2(6)
);
--BATCH--
UPDATE d
SET d.Absent_Category = s.category, d.LastAdjusted = SYSUTCDATETIME()
FROM Dim.AbsentCategory d
JOIN silver_lh.Hr.Absent_Category s ON CAST(s.categoryid AS INT) = d.Absent_CategoryID
WHERE ISNULL(d.Absent_Category,'') <> ISNULL(s.category,'');
--BATCH--
INSERT INTO Dim.AbsentCategory (Absent_CategorySK, Absent_CategoryID, Absent_Category, LastAdjusted)
SELECT CAST(s.categoryid AS INT), CAST(s.categoryid AS INT), s.category, SYSUTCDATETIME()
FROM silver_lh.Hr.Absent_Category s
WHERE NOT EXISTS (SELECT 1 FROM Dim.AbsentCategory d WHERE d.Absent_CategoryID = CAST(s.categoryid AS INT));
--BATCH--
IF OBJECT_ID('Dim.Decision') IS NULL
CREATE TABLE Dim.Decision (
    DecisionSK BIGINT NOT NULL,
    DecisionID INT NOT NULL,
    Decision VARCHAR(50),
    LastAdjusted DATETIME2(6)
);
--BATCH--
UPDATE d
SET d.Decision = s.decision, d.LastAdjusted = SYSUTCDATETIME()
FROM Dim.Decision d
JOIN silver_lh.Hr.Decision s ON CAST(s.decision_id AS INT) = d.DecisionID
WHERE ISNULL(d.Decision,'') <> ISNULL(s.decision,'');
--BATCH--
INSERT INTO Dim.Decision (DecisionSK, DecisionID, Decision, LastAdjusted)
SELECT CAST(s.decision_id AS INT), CAST(s.decision_id AS INT), s.decision, SYSUTCDATETIME()
FROM silver_lh.Hr.Decision s
WHERE NOT EXISTS (SELECT 1 FROM Dim.Decision d WHERE d.DecisionID = CAST(s.decision_id AS INT));
--BATCH--
IF OBJECT_ID('Dim.Misconduct') IS NULL
CREATE TABLE Dim.Misconduct (
    MisconductSK BIGINT NOT NULL,
    MisconductID INT NOT NULL,
    MisconductDesc VARCHAR(50),
    LastAdjusted DATETIME2(6)
);
--BATCH--
UPDATE d
SET d.MisconductDesc = s.miscoductdesc, d.LastAdjusted = SYSUTCDATETIME()
FROM Dim.Misconduct d
JOIN silver_lh.Hr.Misconduct s ON CAST(s.misconductid AS INT) = d.MisconductID
WHERE ISNULL(d.MisconductDesc,'') <> ISNULL(s.miscoductdesc,'');
--BATCH--
INSERT INTO Dim.Misconduct (MisconductSK, MisconductID, MisconductDesc, LastAdjusted)
SELECT CAST(s.misconductid AS INT), CAST(s.misconductid AS INT), s.miscoductdesc, SYSUTCDATETIME()
FROM silver_lh.Hr.Misconduct s
WHERE NOT EXISTS (SELECT 1 FROM Dim.Misconduct d WHERE d.MisconductID = CAST(s.misconductid AS INT));

-- ============================== SCD TYPE 2 DIMS ==============================
--
-- Close-out EndDate is never allowed to precede the row's own StartDate: plain
-- "yesterday" breaks if a row is created and changed again within the same calendar
-- day (only realistic during rapid manual testing, not normal once-daily production
-- runs, but a real invariant violation found live during exactly that kind of test -
-- EndDate ended up before StartDate). Fixed with a CASE that falls back to StartDate
-- itself (a valid single-day record) when StartDate is more recent than yesterday.

IF OBJECT_ID('Dim.Product') IS NULL
CREATE TABLE Dim.Product (
    ProductSK BIGINT NOT NULL,
    ProductID INT NOT NULL,
    Product VARCHAR(50),
    ProductNumber VARCHAR(50),
    UnitPrice FLOAT,
    Department VARCHAR(50),
    StartDate DATE,
    EndDate DATE,
    Active BIT
);
--BATCH--
-- Close out the active version for any ProductID whose tracked attributes changed
-- (whole-row SCD2, per the corrected dimensional model).
UPDATE d
SET d.EndDate = CASE WHEN d.StartDate > DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE))
                      THEN d.StartDate ELSE DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE)) END,
    d.Active = 0
FROM Dim.Product d
JOIN silver_lh.Retail.Product s ON s.ProductID = d.ProductID
WHERE d.Active = 1
  AND (ISNULL(d.Product,'') <> ISNULL(s.Product,'')
    OR ISNULL(d.ProductNumber,'') <> ISNULL(s.ProductNumber,'')
    OR ISNULL(d.UnitPrice,-1) <> ISNULL(s.UnitPrice,-1)
    OR ISNULL(d.Department,'') <> ISNULL(s.Department,''));
--BATCH--
-- Insert a new active version for any ProductID with no current active row - this
-- covers both a business key just closed out above and a brand-new ProductID. A
-- TRUE first-ever version (no prior row of any kind for this ProductID) gets a
-- beginning-of-time StartDate ('1900-01-01'), not today - otherwise every historical
-- Fact row dated before today would fail the effective-dated join in 03_facts.sql
-- and resolve to a NULL ProductSK. Only a version that's replacing a just-closed
-- row gets StartDate = today (the real change-detection date).
INSERT INTO Dim.Product (ProductSK, ProductID, Product, ProductNumber, UnitPrice, Department, StartDate, EndDate, Active)
SELECT
    s.ProductID * 10000 + ISNULL(v.MaxVersion, 0) + 1,
    s.ProductID, s.Product, s.ProductNumber, s.UnitPrice, s.Department,
    CASE WHEN v.MaxVersion IS NULL THEN CAST('2017-01-01' AS DATE) ELSE CAST(SYSUTCDATETIME() AS DATE) END,
    NULL, 1
FROM silver_lh.Retail.Product s
OUTER APPLY (SELECT MAX(dd.ProductSK) - s.ProductID * 10000 AS MaxVersion FROM Dim.Product dd WHERE dd.ProductID = s.ProductID) v
WHERE NOT EXISTS (SELECT 1 FROM Dim.Product d WHERE d.ProductID = s.ProductID AND d.Active = 1);
--BATCH--
IF OBJECT_ID('Dim.POSChannel') IS NULL
CREATE TABLE Dim.POSChannel (
    ChannelSK BIGINT NOT NULL,
    ChannelID INT NOT NULL,
    ChannelNo VARCHAR(50),
    DeviceModel VARCHAR(50),
    SerialNo VARCHAR(50),
    InstallationDate DATE,
    StartDate DATE,
    EndDate DATE,
    Active BIT
);
--BATCH--
-- SCD2 tracked attributes are DeviceModel/SerialNo only - ChannelID/ChannelNo are
-- natural keys (per the corrected dimensional model).
UPDATE d
SET d.EndDate = CASE WHEN d.StartDate > DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE))
                      THEN d.StartDate ELSE DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE)) END,
    d.Active = 0
FROM Dim.POSChannel d
JOIN silver_lh.Retail.POSChannel s ON s.ChannelID = d.ChannelID
WHERE d.Active = 1
  AND (ISNULL(d.DeviceModel,'') <> ISNULL(s.DeviceModel,'')
    OR ISNULL(d.SerialNo,'') <> ISNULL(s.SerialNo,''));
--BATCH--
INSERT INTO Dim.POSChannel (ChannelSK, ChannelID, ChannelNo, DeviceModel, SerialNo, InstallationDate, StartDate, EndDate, Active)
SELECT
    s.ChannelID * 10000 + ISNULL(v.MaxVersion, 0) + 1,
    s.ChannelID, s.ChannelNo, s.DeviceModel, s.SerialNo, s.InstallationDate,
    CASE WHEN v.MaxVersion IS NULL THEN CAST('2017-01-01' AS DATE) ELSE CAST(SYSUTCDATETIME() AS DATE) END,
    NULL, 1
FROM silver_lh.Retail.POSChannel s
OUTER APPLY (SELECT MAX(dd.ChannelSK) - s.ChannelID * 10000 AS MaxVersion FROM Dim.POSChannel dd WHERE dd.ChannelID = s.ChannelID) v
WHERE NOT EXISTS (SELECT 1 FROM Dim.POSChannel d WHERE d.ChannelID = s.ChannelID AND d.Active = 1);
--BATCH--
IF OBJECT_ID('Dim.Vendor') IS NULL
CREATE TABLE Dim.Vendor (
    VendorSK BIGINT NOT NULL,
    VendorID INT NOT NULL,
    VendorNo INT,
    VendorName VARCHAR(250),
    RegistrationNo VARCHAR(30),
    VendorAddress VARCHAR(50),
    CityName VARCHAR(50),
    [State] VARCHAR(50),
    StartDate DATE,
    EndDate DATE,
    Active BIT
);
--BATCH--
-- SCD2 on everything except VendorID/VendorNo (the natural keys), per the corrected
-- dimensional model (Requirement 5 - track vendor info changes for delivery impact).
UPDATE d
SET d.EndDate = CASE WHEN d.StartDate > DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE))
                      THEN d.StartDate ELSE DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE)) END,
    d.Active = 0
FROM Dim.Vendor d
JOIN silver_lh.Retail.Vendor s ON s.VendorID = d.VendorID
WHERE d.Active = 1
  AND (ISNULL(d.VendorName,'') <> ISNULL(s.VendorName,'')
    OR ISNULL(d.RegistrationNo,'') <> ISNULL(s.RegistrationNo,'')
    OR ISNULL(d.VendorAddress,'') <> ISNULL(s.VendorAddress,'')
    OR ISNULL(d.CityName,'') <> ISNULL(s.CityName,'')
    OR ISNULL(d.[State],'') <> ISNULL(s.[State],''));
--BATCH--
INSERT INTO Dim.Vendor (VendorSK, VendorID, VendorNo, VendorName, RegistrationNo, VendorAddress, CityName, [State], StartDate, EndDate, Active)
SELECT
    s.VendorID * 10000 + ISNULL(v.MaxVersion, 0) + 1,
    s.VendorID, s.VendorNo, s.VendorName, s.RegistrationNo, s.VendorAddress, s.CityName, s.[State],
    CASE WHEN v.MaxVersion IS NULL THEN CAST('2017-01-01' AS DATE) ELSE CAST(SYSUTCDATETIME() AS DATE) END,
    NULL, 1
FROM silver_lh.Retail.Vendor s
OUTER APPLY (SELECT MAX(dd.VendorSK) - s.VendorID * 10000 AS MaxVersion FROM Dim.Vendor dd WHERE dd.VendorID = s.VendorID) v
WHERE NOT EXISTS (SELECT 1 FROM Dim.Vendor d WHERE d.VendorID = s.VendorID AND d.Active = 1);
--BATCH--
IF OBJECT_ID('Dim.Employee') IS NULL
CREATE TABLE Dim.Employee (
    EmployeeSK BIGINT NOT NULL,
    EmployeeID INT NOT NULL,
    EmployeeNo VARCHAR(50),
    EmployeeName VARCHAR(250),
    DOB DATE,
    MaritalStatus VARCHAR(50),
    StartDate DATE,
    EndDate DATE,
    Active BIT
);
--BATCH--
-- Whole-row SCD2 (EmployeeName/DOB/MaritalStatus), per the existing simplification
-- decision - EmployeeID/EmployeeNo are natural keys. This is what makes Requirement 7
-- (marital status change effect on overtime hours) answerable.
UPDATE d
SET d.EndDate = CASE WHEN d.StartDate > DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE))
                      THEN d.StartDate ELSE DATEADD(DAY, -1, CAST(SYSUTCDATETIME() AS DATE)) END,
    d.Active = 0
FROM Dim.Employee d
JOIN silver_lh.Retail.Employee s ON s.EmployeeID = d.EmployeeID
WHERE d.Active = 1
  AND (ISNULL(d.EmployeeName,'') <> ISNULL(s.EmployeeName,'')
    OR ISNULL(d.DOB,'1900-01-01') <> ISNULL(s.DOB,'1900-01-01')
    OR ISNULL(d.MaritalStatus,'') <> ISNULL(s.MaritalStatus,''));
--BATCH--
INSERT INTO Dim.Employee (EmployeeSK, EmployeeID, EmployeeNo, EmployeeName, DOB, MaritalStatus, StartDate, EndDate, Active)
SELECT
    s.EmployeeID * 10000 + ISNULL(v.MaxVersion, 0) + 1,
    s.EmployeeID, s.EmployeeNo, s.EmployeeName, s.DOB, s.MaritalStatus,
    CASE WHEN v.MaxVersion IS NULL THEN CAST('2017-01-01' AS DATE) ELSE CAST(SYSUTCDATETIME() AS DATE) END,
    NULL, 1
FROM silver_lh.Retail.Employee s
OUTER APPLY (SELECT MAX(dd.EmployeeSK) - s.EmployeeID * 10000 AS MaxVersion FROM Dim.Employee dd WHERE dd.EmployeeID = s.EmployeeID) v
WHERE NOT EXISTS (SELECT 1 FROM Dim.Employee d WHERE d.EmployeeID = s.EmployeeID AND d.Active = 1);
--BATCH--
SELECT 'Dim.Store' AS TableName, COUNT(*) AS [RowCount] FROM Dim.Store
UNION ALL SELECT 'Dim.Product', COUNT(*) FROM Dim.Product
UNION ALL SELECT 'Dim.Promotion', COUNT(*) FROM Dim.Promotion
UNION ALL SELECT 'Dim.POSChannel', COUNT(*) FROM Dim.POSChannel
UNION ALL SELECT 'Dim.Customer', COUNT(*) FROM Dim.Customer
UNION ALL SELECT 'Dim.Vendor', COUNT(*) FROM Dim.Vendor
UNION ALL SELECT 'Dim.Employee', COUNT(*) FROM Dim.Employee
UNION ALL SELECT 'Dim.AbsentCategory', COUNT(*) FROM Dim.AbsentCategory
UNION ALL SELECT 'Dim.Decision', COUNT(*) FROM Dim.Decision
UNION ALL SELECT 'Dim.Misconduct', COUNT(*) FROM Dim.Misconduct;
