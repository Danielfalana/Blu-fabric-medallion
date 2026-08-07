-- Gold fact tables under the Fact schema. TRUE APPEND-ONLY, per the standing rule that
-- Gold is never dropped and recreated - tables are created ONCE (IF OBJECT_ID(...) IS
-- NULL) and never dropped again afterward, since Silver now only ever holds the
-- current incremental batch (yesterday's data, or Bronze rows not yet reflected in
-- Gold - see notebooks/silver_transform.py). Gold is the only layer that accumulates
-- full history, so dropping the Fact tables on every run would destroy that history -
-- this was a real bug in an earlier version (documented and fixed): the original
-- DROP TABLE IF EXISTS + CREATE pattern silently discarded all previously accumulated
-- Gold data on every re-run.
--
-- All 5 facts get a WHERE NOT EXISTS duplicate-safety net. SalesTransaction/
-- PurchaseTransaction check the real TransactionID column directly. The three HR
-- facts don't carry a natural key into Gold (only surrogate FKs), so their guard
-- checks the reconstructed grain instead (EmployeeSK + DateSK, matching Silver's own
-- dedup grain). This isn't redundant with Silver's incremental filter - it's a real,
-- necessary second line of defense: found live when the Dim surrogate-key migration
-- first ran against tables that already existed from a prior run - HR facts had no
-- guard at the time and silently doubled. Fixed by adding the guard here.
--
-- EFFECTIVE-DATED JOINS FOR SCD2 DIMS: now that Product, POSChannel, Vendor, and
-- Employee accumulate real version history (see 02_dimensions.sql), a Fact row must
-- resolve to whichever dimension version was actually active on the transaction's own
-- business date - not just whatever happens to be the current active row today. Every
-- join to one of these 4 dims below is qualified with
-- "<event date> >= <dim>.StartDate AND (<dim>.EndDate IS NULL OR <event date> <=
-- <dim>.EndDate)" - NOT a plain BETWEEN, since the currently-active version's EndDate
-- is NULL (open-ended), not a '9999-12-31' sentinel, and BETWEEN against a NULL bound
-- always evaluates to unknown/false. This is what actually makes Requirements 3 (POS
-- device replacement frequency), 5 (vendor info change impact), 6 (product rebranding
-- effect on sales), and 7 (marital status change effect on overtime) answerable - a
-- flat business-key join can't distinguish which version was true at the time. SCD
-- Type 1 dims (Store, Customer, Promotion, AbsentCategory, Decision, Misconduct) keep
-- a plain business-key join since they only ever have one row per key.
--
-- TransactionID is carried into Gold (the drafted EDW.SalesTransaction/PurchaseTransaction
-- DDL only had TransactionNO, not TransactionID) specifically so this append-only load
-- has a guaranteed-unique key to check against - a deliberate, justified deviation from
-- the draft to make incremental loading actually workable.
--
-- Once a Fact row is inserted it is never revisited, even if the Dim later changes
-- further - this is correct SCD2 semantics: a transaction should always point at the
-- dimension attributes as they were true at the moment the transaction happened.

IF OBJECT_ID('Fact.SalesTransaction') IS NULL
CREATE TABLE Fact.SalesTransaction (
    SalesTransactionSK BIGINT IDENTITY NOT NULL,
    TransactionID INT NOT NULL,
    TransactionNO VARCHAR(50),
    TransactionDateSK INT,
    TransactionHourSK INT,
    OrderDateSK INT,
    OrderHourSK INT,
    DeliveryDateSK INT,
    DeliveryHourSK INT,
    ChannelSK BIGINT,
    CustomerSK BIGINT,
    EmployeeSK BIGINT,
    ProductSK BIGINT,
    StoreSK BIGINT,
    PromotionSK BIGINT,
    Quantity INT,
    TaxAmount FLOAT,
    LineAmount FLOAT,
    LineDiscountAmount FLOAT,
    LoadDate DATETIME2(6)
);
--BATCH--
INSERT INTO Fact.SalesTransaction (TransactionID, TransactionNO, TransactionDateSK, TransactionHourSK,
    OrderDateSK, OrderHourSK, DeliveryDateSK, DeliveryHourSK, ChannelSK, CustomerSK, EmployeeSK,
    ProductSK, StoreSK, PromotionSK, Quantity, TaxAmount, LineAmount, LineDiscountAmount, LoadDate)
SELECT
    s.TransactionID, s.TransactionNO,
    dd1.DateKey, dt1.TimeKey,
    dd2.DateKey, dt2.TimeKey,
    dd3.DateKey, dt3.TimeKey,
    ch.ChannelSK, cu.CustomerSK, em.EmployeeSK, pr.ProductSK, st.StoreSK, pm.PromotionSK,
    s.Quantity, s.TaxAmount, s.LineAmount, s.LineDiscountAmount, SYSUTCDATETIME()
FROM silver_lh.Retail.SalesTransaction s
LEFT JOIN Dim.[Date] dd1 ON dd1.[Date] = s.TransactionDate
LEFT JOIN Dim.[Time] dt1 ON dt1.[Hour] = s.TransactionHour
LEFT JOIN Dim.[Date] dd2 ON dd2.[Date] = s.OrderDate
LEFT JOIN Dim.[Time] dt2 ON dt2.[Hour] = s.OrderHour
LEFT JOIN Dim.[Date] dd3 ON dd3.[Date] = s.DeliveryDate
LEFT JOIN Dim.[Time] dt3 ON dt3.[Hour] = s.DeliveryHour
LEFT JOIN Dim.POSChannel ch ON ch.ChannelID = s.ChannelID AND s.TransactionDate >= ch.StartDate AND (ch.EndDate IS NULL OR s.TransactionDate <= ch.EndDate)
LEFT JOIN Dim.Customer cu ON cu.CustomerID = s.CustomerID
LEFT JOIN Dim.Employee em ON em.EmployeeID = s.EmployeeID AND s.TransactionDate >= em.StartDate AND (em.EndDate IS NULL OR s.TransactionDate <= em.EndDate)
LEFT JOIN Dim.Product pr ON pr.ProductID = s.ProductID AND s.TransactionDate >= pr.StartDate AND (pr.EndDate IS NULL OR s.TransactionDate <= pr.EndDate)
LEFT JOIN Dim.Store st ON st.StoreID = s.StoreID
LEFT JOIN Dim.Promotion pm ON pm.PromotionID = s.PromotionID
WHERE NOT EXISTS (
    SELECT 1 FROM Fact.SalesTransaction f WHERE f.TransactionID = s.TransactionID
);
--BATCH--
IF OBJECT_ID('Fact.PurchaseTransaction') IS NULL
CREATE TABLE Fact.PurchaseTransaction (
    PurchaseTransactionSK BIGINT IDENTITY NOT NULL,
    TransactionID INT NOT NULL,
    TransactionNO VARCHAR(50),
    TransactionDateSK INT,
    TransactionHourSK INT,
    OrderDateSK INT,
    OrderHourSK INT,
    DeliveryDateSK INT,
    DeliveryHourSK INT,
    ShipDateSK INT,
    ShipHourSK INT,
    VendorSK BIGINT,
    EmployeeSK BIGINT,
    ProductSK BIGINT,
    StoreSK BIGINT,
    Quantity INT,
    TaxAmount FLOAT,
    LineAmount FLOAT,
    LoadDate DATETIME2(6)
);
--BATCH--
INSERT INTO Fact.PurchaseTransaction (TransactionID, TransactionNO, TransactionDateSK, TransactionHourSK,
    OrderDateSK, OrderHourSK, DeliveryDateSK, DeliveryHourSK, ShipDateSK, ShipHourSK, VendorSK,
    EmployeeSK, ProductSK, StoreSK, Quantity, TaxAmount, LineAmount, LoadDate)
SELECT
    p.TransactionID, p.TransactionNO,
    dd1.DateKey, dt1.TimeKey,
    dd2.DateKey, dt2.TimeKey,
    dd3.DateKey, dt3.TimeKey,
    dd4.DateKey, dt4.TimeKey,
    ve.VendorSK, em.EmployeeSK, pr.ProductSK, st.StoreSK,
    p.Quantity, p.TaxAmount, p.LineAmount, SYSUTCDATETIME()
FROM silver_lh.Retail.PurchaseTransaction p
LEFT JOIN Dim.[Date] dd1 ON dd1.[Date] = p.TransactionDate
LEFT JOIN Dim.[Time] dt1 ON dt1.[Hour] = p.TransactionHour
LEFT JOIN Dim.[Date] dd2 ON dd2.[Date] = p.OrderDate
LEFT JOIN Dim.[Time] dt2 ON dt2.[Hour] = p.OrderHour
LEFT JOIN Dim.[Date] dd3 ON dd3.[Date] = p.DeliveryDate
LEFT JOIN Dim.[Time] dt3 ON dt3.[Hour] = p.DeliveryHour
LEFT JOIN Dim.[Date] dd4 ON dd4.[Date] = p.ShipDate
LEFT JOIN Dim.[Time] dt4 ON dt4.[Hour] = p.ShipHour
LEFT JOIN Dim.Vendor ve ON ve.VendorID = p.VendorID AND p.TransactionDate >= ve.StartDate AND (ve.EndDate IS NULL OR p.TransactionDate <= ve.EndDate)
LEFT JOIN Dim.Employee em ON em.EmployeeID = p.EmployeeID AND p.TransactionDate >= em.StartDate AND (em.EndDate IS NULL OR p.TransactionDate <= em.EndDate)
LEFT JOIN Dim.Product pr ON pr.ProductID = p.ProductID AND p.TransactionDate >= pr.StartDate AND (pr.EndDate IS NULL OR p.TransactionDate <= pr.EndDate)
LEFT JOIN Dim.Store st ON st.StoreID = p.StoreID
WHERE NOT EXISTS (
    SELECT 1 FROM Fact.PurchaseTransaction f WHERE f.TransactionID = p.TransactionID
);
--BATCH--
IF OBJECT_ID('Fact.AbsentFact') IS NULL
CREATE TABLE Fact.AbsentFact (
    Absent_FactSK BIGINT IDENTITY NOT NULL,
    EmployeeSK BIGINT,
    StoreSK BIGINT,
    AbsentDateSK INT,
    AbsentHour INT,
    Absent_CategorySK BIGINT,
    LoadDate DATETIME2(6)
);
--BATCH--
INSERT INTO Fact.AbsentFact (EmployeeSK, StoreSK, AbsentDateSK, AbsentHour, Absent_CategorySK, LoadDate)
SELECT
    em.EmployeeSK, st.StoreSK, dd.DateKey,
    CAST(a.AbsentHour AS INT), ac.Absent_CategorySK, SYSUTCDATETIME()
FROM silver_lh.Hr.Absent_Fact a
LEFT JOIN Dim.Employee em ON em.EmployeeID = CAST(a.EmployeeID AS INT) AND a.AbsentDate >= em.StartDate AND (em.EndDate IS NULL OR a.AbsentDate <= em.EndDate)
LEFT JOIN Dim.Store st ON st.StoreID = CAST(a.StoreID AS INT)
LEFT JOIN Dim.[Date] dd ON dd.[Date] = a.AbsentDate
LEFT JOIN Dim.AbsentCategory ac ON ac.Absent_CategoryID = CAST(a.Absent_CategoryID AS INT)
WHERE NOT EXISTS (
    SELECT 1 FROM Fact.AbsentFact f WHERE f.EmployeeSK = em.EmployeeSK AND f.AbsentDateSK = dd.DateKey
);
--BATCH--
IF OBJECT_ID('Fact.MisconductFact') IS NULL
CREATE TABLE Fact.MisconductFact (
    Misconduct_FactSK BIGINT IDENTITY NOT NULL,
    EmployeeSK BIGINT,
    StoreSK BIGINT,
    MisconductDateSK INT,
    MisconductSK BIGINT,
    DecisionSK BIGINT,
    LoadDate DATETIME2(6)
);
--BATCH--
INSERT INTO Fact.MisconductFact (EmployeeSK, StoreSK, MisconductDateSK, MisconductSK, DecisionSK, LoadDate)
SELECT
    em.EmployeeSK, st.StoreSK, dd.DateKey, mc.MisconductSK, de.DecisionSK, SYSUTCDATETIME()
FROM silver_lh.Hr.Misconduct_Fact m
LEFT JOIN Dim.Employee em ON em.EmployeeID = CAST(m.EmployeeID AS INT) AND m.MisconductDate >= em.StartDate AND (em.EndDate IS NULL OR m.MisconductDate <= em.EndDate)
LEFT JOIN Dim.Store st ON st.StoreID = CAST(m.StoreID AS INT)
LEFT JOIN Dim.[Date] dd ON dd.[Date] = m.MisconductDate
LEFT JOIN Dim.Misconduct mc ON mc.MisconductID = CAST(m.MisconductID AS INT)
LEFT JOIN Dim.Decision de ON de.DecisionID = CAST(m.DecisionID AS INT)
WHERE NOT EXISTS (
    SELECT 1 FROM Fact.MisconductFact f WHERE f.EmployeeSK = em.EmployeeSK AND f.MisconductDateSK = dd.DateKey
);
--BATCH--
IF OBJECT_ID('Fact.OvertimeFact') IS NULL
CREATE TABLE Fact.OvertimeFact (
    OvertimeSK BIGINT IDENTITY NOT NULL,
    EmployeeSK BIGINT,
    EmployeeName VARCHAR(250),
    OverTimeDateSK INT,
    Overtime_StartTimeSK INT,
    Overtime_EndTimeSK INT,
    LoadDate DATETIME2(6)
);
--BATCH--
INSERT INTO Fact.OvertimeFact (EmployeeSK, EmployeeName, OverTimeDateSK, Overtime_StartTimeSK, Overtime_EndTimeSK, LoadDate)
SELECT
    em.EmployeeSK, o.EmployeeName, dd.DateKey, dt1.TimeKey, dt2.TimeKey, SYSUTCDATETIME()
FROM silver_lh.Hr.Overtime_Fact o
LEFT JOIN Dim.Employee em ON em.EmployeeNo = o.EmployeeNo AND o.OverTimeDate >= em.StartDate AND (em.EndDate IS NULL OR o.OverTimeDate <= em.EndDate)
LEFT JOIN Dim.[Date] dd ON dd.[Date] = o.OverTimeDate
LEFT JOIN Dim.[Time] dt1 ON dt1.[Hour] = o.Overtime_StartHour
LEFT JOIN Dim.[Time] dt2 ON dt2.[Hour] = o.Overtime_EndHour
WHERE NOT EXISTS (
    SELECT 1 FROM Fact.OvertimeFact f WHERE f.EmployeeSK = em.EmployeeSK AND f.OverTimeDateSK = dd.DateKey
);
