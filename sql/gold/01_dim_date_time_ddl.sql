-- Dim.Date / Dim.Time table structure only - data is loaded from Python (see
-- notebooks/gold_transform.py's build_dim_date_rows/build_dim_time_rows). Fabric
-- Warehouse's distributed query engine rejects any INSERT into a user table that
-- sources from a system catalog view (sys.all_columns), and separately rejects
-- recursive CTEs with MAXRECURSION - both verified live by direct testing - so
-- generating the date/hour tally in T-SQL isn't viable here.
--
-- STANDING RULE (explicit user correction): Gold tables are created ONCE and never
-- dropped again - only Silver gets truncated+reloaded each run. Dim.Date/Dim.Time are
-- static reference ranges (2017-01-01 to 2027-12-31, all 24 hours) - the load logic
-- (see gold_transform.py) inserts only whatever DateKey/TimeKey rows are still
-- missing, so once the full range exists a normal run is a no-op here.

IF OBJECT_ID('Dim.Date') IS NULL
CREATE TABLE Dim.[Date] (
    DateKey INT NOT NULL,
    [Date] DATE NOT NULL,
    [Day] INT,
    DayName VARCHAR(20),
    Weekday INT,
    WeekNumber INT,
    WeekendOrWeekday VARCHAR(10),
    MonthNumber INT,
    MonthName VARCHAR(20),
    [Quarter] VARCHAR(10),
    [Year] INT,
    LastAdjusted DATETIME2(6)
);
--BATCH--
IF OBJECT_ID('Dim.Time') IS NULL
CREATE TABLE Dim.[Time] (
    TimeKey INT NOT NULL,
    [Hour] INT,
    PeriodOfDay VARCHAR(20),
    LastAdjusted DATETIME2(6)
);
