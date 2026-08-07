-- DimDate / DimTime for gold_wh.
-- Date range 2017-01-01 to 2027-12-31, computed from the real min/max dates found
-- across every Silver fact table's date columns (2017-01-01 to 2027-03-06), rounded
-- out to full calendar years - not the drafted STTM's hardcoded @Year = 2040.
-- Tally numbers materialized into a physical staging table first, then DimDate is
-- built by reading from THAT table - Fabric Warehouse rejects combining a system
-- catalog view (sys.all_columns) directly with an INSERT in the same distributed
-- query ("references an object that is not supported in distributed processing
-- mode"), and separately rejects recursive CTEs with MAXRECURSION - both verified
-- live, not assumed.

IF OBJECT_ID('dbo._Tally') IS NOT NULL DROP TABLE dbo._Tally;

CREATE TABLE dbo._Tally (n INT NOT NULL);
--BATCH--
INSERT INTO dbo._Tally (n)
SELECT TOP (4018) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS n
FROM sys.all_columns a CROSS JOIN sys.all_columns b;
--BATCH--
IF OBJECT_ID('dbo.DimDate') IS NOT NULL DROP TABLE dbo.DimDate;

CREATE TABLE dbo.DimDate (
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
WITH Dates AS (
    SELECT DATEADD(DAY, n, CAST('2017-01-01' AS DATE)) AS [Date]
    FROM dbo._Tally
    WHERE DATEADD(DAY, n, CAST('2017-01-01' AS DATE)) <= '2027-12-31'
)
INSERT INTO dbo.DimDate (DateKey, [Date], [Day], DayName, Weekday, WeekNumber, WeekendOrWeekday,
                         MonthNumber, MonthName, [Quarter], [Year], LastAdjusted)
SELECT
    CAST(CONVERT(VARCHAR(8), [Date], 112) AS INT),
    [Date],
    DATEPART(DAY, [Date]),
    DATENAME(WEEKDAY, [Date]),
    DATEPART(WEEKDAY, [Date]),
    DATEPART(WEEK, [Date]),
    CASE WHEN DATEPART(WEEKDAY, [Date]) IN (1, 7) THEN 'Weekend' ELSE 'Weekday' END,
    MONTH([Date]),
    DATENAME(MONTH, [Date]),
    'Q' + CAST(DATEPART(QUARTER, [Date]) AS VARCHAR(1)),
    YEAR([Date]),
    SYSUTCDATETIME()
FROM Dates;
--BATCH--
SELECT COUNT(*) AS DimDate_RowCount, MIN([Date]) AS MinDate, MAX([Date]) AS MaxDate FROM dbo.DimDate;
--BATCH--
IF OBJECT_ID('dbo.DimTime') IS NOT NULL DROP TABLE dbo.DimTime;

CREATE TABLE dbo.DimTime (
    TimeKey INT IDENTITY(1,1) NOT NULL,
    [Hour] INT,
    PeriodOfDay VARCHAR(20),
    LastAdjusted DATETIME2(6)
);
--BATCH--
INSERT INTO dbo.DimTime ([Hour], PeriodOfDay, LastAdjusted)
SELECT
    n AS [Hour],
    CASE
        WHEN n BETWEEN 0 AND 3 THEN 'MidNight'
        WHEN n BETWEEN 4 AND 6 THEN 'Early Morning'
        WHEN n BETWEEN 7 AND 11 THEN 'Morning'
        WHEN n = 12 THEN 'Noon'
        WHEN n BETWEEN 13 AND 16 THEN 'Afternoon'
        WHEN n BETWEEN 17 AND 20 THEN 'Evening'
        WHEN n BETWEEN 21 AND 23 THEN 'Night'
    END,
    SYSUTCDATETIME()
FROM dbo._Tally
WHERE n BETWEEN 0 AND 23;
--BATCH--
SELECT COUNT(*) AS DimTime_RowCount, MIN([Hour]) AS MinHour, MAX([Hour]) AS MaxHour FROM dbo.DimTime;
--BATCH--
DROP TABLE dbo._Tally;
