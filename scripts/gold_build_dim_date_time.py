"""
Populate DimDate / DimTime in gold_wh. Generated in Python and bulk-loaded via
parameterized executemany, rather than in T-SQL - Fabric Warehouse's distributed
query engine rejects any INSERT into a user table sourced from a system catalog
view (sys.all_columns) and rejects recursive CTEs with MAXRECURSION (both verified
live), so the usual T-SQL tally-table pattern for generating a date sequence isn't
viable here. Table structures are created by sql/gold/01_dim_date_time_ddl.sql.

Range: 2017-01-01 to 2027-12-31 - computed from the real min/max dates found across
every Silver fact table's date columns (2017-01-01 to 2027-03-06), rounded out to
full calendar years, not the drafted STTM's hardcoded @Year = 2040.
"""
import datetime
import sys

sys.path.insert(0, "scripts")
from gold_sql import get_connection  # noqa: E402

START_DATE = datetime.date(2017, 1, 1)
END_DATE = datetime.date(2027, 12, 31)

WEEKDAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
MONTH_NAMES = ["January", "February", "March", "April", "May", "June", "July",
               "August", "September", "October", "November", "December"]


def period_of_day(hour):
    if 0 <= hour <= 3:
        return "MidNight"
    if 4 <= hour <= 6:
        return "Early Morning"
    if 7 <= hour <= 11:
        return "Morning"
    if hour == 12:
        return "Noon"
    if 13 <= hour <= 16:
        return "Afternoon"
    if 17 <= hour <= 20:
        return "Evening"
    return "Night"


def build_dim_date_rows():
    rows = []
    now = datetime.datetime.utcnow()
    d = START_DATE
    while d <= END_DATE:
        iso_weekday = d.isoweekday()  # Monday=1..Sunday=7
        # T-SQL DATEPART(WEEKDAY, ...) default @@DATEFIRST=7(Sunday)=1: Sun=1..Sat=7
        sql_weekday = (iso_weekday % 7) + 1
        rows.append((
            int(d.strftime("%Y%m%d")),
            d,
            d.day,
            WEEKDAY_NAMES[iso_weekday - 1],
            sql_weekday,
            int(d.strftime("%W")) + 1,
            "Weekend" if sql_weekday in (1, 7) else "Weekday",
            d.month,
            MONTH_NAMES[d.month - 1],
            f"Q{(d.month - 1) // 3 + 1}",
            d.year,
            now,
        ))
        d += datetime.timedelta(days=1)
    return rows


def build_dim_time_rows():
    now = datetime.datetime.utcnow()
    return [(h, period_of_day(h), now) for h in range(24)]


def main():
    conn = get_connection()
    cur = conn.cursor()
    cur.fast_executemany = True  # batches params into far fewer round-trips than default executemany
    cur.execute("TRUNCATE TABLE Dim.[Date]")
    cur.execute("TRUNCATE TABLE Dim.[Time]")

    date_rows = build_dim_date_rows()
    cur.executemany(
        "INSERT INTO Dim.[Date] (DateKey, [Date], [Day], DayName, Weekday, WeekNumber, "
        "WeekendOrWeekday, MonthNumber, MonthName, [Quarter], [Year], LastAdjusted) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        date_rows,
    )
    print(f"Dim.Date: {len(date_rows)} rows inserted.")

    time_rows = build_dim_time_rows()
    cur.executemany(
        "INSERT INTO Dim.[Time] ([Hour], PeriodOfDay, LastAdjusted) VALUES (?, ?, ?)",
        time_rows,
    )
    print(f"Dim.Time: {len(time_rows)} rows inserted.")

    cur.execute("SELECT COUNT(*) FROM Dim.[Date]")
    print("Dim.Date row count (verified):", cur.fetchone()[0])
    cur.execute("SELECT COUNT(*) FROM Dim.[Time]")
    print("Dim.Time row count (verified):", cur.fetchone()[0])
    conn.close()


if __name__ == "__main__":
    main()
