import csv
import os
import math
import hashlib
from pathlib import Path
from collections import Counter

RAW_PATH = Path(
    os.environ.get(
        "IDS_RAW_DATA_PATH",
        str(Path.home() / "Downloads" / "TrafficLabelling ")
    )
)

files = sorted(RAW_PATH.glob("*.csv"))

missing = Counter()
nan_values = Counter()
infinite_values = Counter()
invalid_numeric = Counter()
encoding_errors = Counter()
empty_labels = Counter()

infiltration_hashes = Counter()

duplicate_matches = 0
empty_web_rows = 0
total_rows = 0


def fingerprint(row):
    content = "\x1f".join(
        value.strip() for value in row[:-1]
    )

    return hashlib.sha256(
        content.encode("utf-8")
    ).digest()


# 1. Index Infiltration records

infiltration_file = next(
    f for f in files
    if "Infilteration" in f.name
)

with infiltration_file.open(
        encoding="utf-8-sig",
        errors="replace",
        newline=""
) as f:

    reader = csv.reader(f)
    next(reader)

    for row in reader:

        if len(row) == 85:
            infiltration_hashes[fingerprint(row)] += 1


print("Infiltration index created")

print("=" * 65)
print("CICIDS2017 - DATA QUALITY AUDIT")
print("=" * 65)


# 2. Audit CSV files

for file in files:

    print("\nProcessing:", file.name, flush=True)

    with file.open(
            encoding="utf-8-sig",
            errors="replace",
            newline=""
    ) as f:

        reader = csv.reader(f)

        header = [
            c.strip() for c in next(reader)
        ]

        for row in reader:

            if len(row) != len(header):
                continue

            total_rows += 1

            label = row[-1].strip()

            # Missing labels

            if not label:

                empty_labels[file.name] += 1

                if "WebAttacks" in file.name:

                    empty_web_rows += 1

                    key = fingerprint(row)

                    if infiltration_hashes[key] > 0:

                        duplicate_matches += 1

                        infiltration_hashes[key] -= 1

            # Encoding errors

            if "\ufffd" in label:
                encoding_errors[label] += 1

            # Numeric data quality

            for i in range(3 - 1, 84):

                # Metadata and duplicated feature
                if i in (3, 6, 61):
                    continue

                name = header[i]

                value = row[i].strip()

                if not value:

                    missing[name] += 1

                    continue

                try:

                    number = float(value)

                    if math.isnan(number):
                        nan_values[name] += 1

                    elif math.isinf(number):
                        infinite_values[name] += 1

                except ValueError:

                    invalid_numeric[name] += 1


# 3. Audit results

print("\n" + "=" * 65)
print("QUALITY AUDIT RESULTS")
print("=" * 65)

print("Total rows:", total_rows)

print("Empty labels:", sum(empty_labels.values()))

print("Unlabelled WebAttacks rows:", empty_web_rows)

print("Exact matches with Infiltration:", duplicate_matches)

if empty_web_rows:

    print(
        "Matching percentage:",
        round(
            duplicate_matches / empty_web_rows * 100,
            4
        )
    )


def report(title, counter):

    print("\n" + title)

    print("Total affected cells:", sum(counter.values()))

    for name, count in counter.most_common():

        print(f"  {name}: {count:,}")


report("EMPTY LABELS BY FILE", empty_labels)

report("MISSING NUMERIC VALUES", missing)

report("NAN VALUES", nan_values)

report("INFINITE VALUES", infinite_values)

report("INVALID NUMERIC VALUES", invalid_numeric)

report("LABEL ENCODING ERRORS", encoding_errors)

print("\nDATA QUALITY AUDIT COMPLETED")