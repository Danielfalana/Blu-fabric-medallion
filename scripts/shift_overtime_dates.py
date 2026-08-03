"""
One-time data-prep fix for the Tesca portfolio demo.

OvertimeData.csv's StartOvertime/EndOvertime dates topped out at 2025-12-12 - entirely
in the past relative to any real-world pipeline run - while every other source
(SalesTransaction, PurchaseTransaction, absent_data.csv, misconduct_trans.csv) already
extends to ~2026-12-31. An incremental "yesterday" pipeline filter would therefore never
find Overtime rows to process.

This shifts every StartOvertime/EndOvertime pair forward by the same number of days so the
file's max date lines up with the other sources' ~2026-12-31 upper bound. The same offset is
applied to both columns per row, so each row's overtime duration (End - Start) is unchanged -
only the calendar date moves, not the elapsed time worked.

The original file is backed up once (not re-backed-up on subsequent runs) before being
overwritten in place, since the pipeline reads this exact filename/path.
"""
import csv
import datetime
import os
import re
import shutil

BASE = r"C:\Users\moyin\OneDrive\Documents\M Fabric Project\HR data files"
SRC = os.path.join(BASE, "OvertimeData.csv")
BACKUP = os.path.join(BASE, "OvertimeData - ORIGINAL BACKUP.csv")
TMP = os.path.join(BASE, "OvertimeData.csv.tmp")

START_COL = 4  # StartOvertime
END_COL = 5    # EndOvertime

TARGET_MAX = datetime.date(2026, 12, 31)  # align with Sales/Absence/Misconduct upper bound


DT_RE = re.compile(r"^(\d{1,2})[/-](\d{1,2})[/-](\d{4})\s+(\d{1,2}):(\d{2})$")


def parse_dt(s):
    # File mixes "/" and "-" separators (e.g. "13/11/2020 1:00" and "01-01-2026 9:00").
    # Day-first either way - "13/11/2020" proves it (13 can't be a month), and it matches
    # the DD-MM-YYYY convention already confirmed in absent_data.csv/misconduct_trans.csv.
    m = DT_RE.match(s.strip())
    if not m:
        raise ValueError(f"Unrecognized date format: {s!r}")
    day, month, year, hour, minute = (int(g) for g in m.groups())
    return datetime.datetime(year, month, day, hour, minute)


def fmt_dt(dt):
    # Normalize output to a single consistent DD/MM/YYYY H:MM style (fixes the mixed
    # separator data-quality issue found in the source file), non-padded hour to match
    # the file's existing convention, zero-padded day/month/minute.
    return f"{dt.day:02d}/{dt.month:02d}/{dt.year} {dt.hour}:{dt.minute:02d}"


def main():
    # Pass 1: find current max StartOvertime date to compute the offset
    current_max = None
    with open(SRC, newline="", encoding="cp1252") as f:
        r = csv.reader(f)
        header = next(r)
        for row in r:
            d = parse_dt(row[START_COL]).date()
            if current_max is None or d > current_max:
                current_max = d

    offset_days = (TARGET_MAX - current_max).days
    print(f"Current max StartOvertime date: {current_max}")
    print(f"Target max date:                {TARGET_MAX}")
    print(f"Applying offset:                +{offset_days} days")

    if offset_days <= 0:
        print("Offset is zero or negative - nothing to do, aborting without changes.")
        return

    if not os.path.exists(BACKUP):
        shutil.copy2(SRC, BACKUP)
        print(f"Backed up original to: {BACKUP}")
    else:
        print(f"Backup already exists at {BACKUP} - leaving it as the original, not re-backing-up.")

    delta = datetime.timedelta(days=offset_days)

    # Pass 2: write the shifted file
    row_count = 0
    new_max = None
    with open(SRC, newline="", encoding="cp1252") as fin, open(TMP, "w", newline="", encoding="cp1252") as fout:
        r = csv.reader(fin)
        w = csv.writer(fout)
        w.writerow(next(r))  # header
        for row in r:
            start = parse_dt(row[START_COL]) + delta
            end = parse_dt(row[END_COL]) + delta
            row[START_COL] = fmt_dt(start)
            row[END_COL] = fmt_dt(end)
            w.writerow(row)
            row_count += 1
            if new_max is None or start.date() > new_max:
                new_max = start.date()

    os.replace(TMP, SRC)
    print(f"Rewrote {row_count} rows in {SRC}")
    print(f"New max StartOvertime date: {new_max}")


if __name__ == "__main__":
    main()
