import csv
import os
import re
from pathlib import Path
from collections import Counter


RAW_PATH = Path(
    os.environ.get(
        "IDS_RAW_DATA_PATH",
        str(Path.home() / "Downloads" / "TrafficLabelling ")
    )
)

files = sorted(RAW_PATH.glob("*.csv"))

if not files:
    raise FileNotFoundError(
        f"No CSV files found in {RAW_PATH}"
    )


def normalize_column(name):

    name = name.strip().lower()

    name = name.replace("/s", "_per_second")

    name = re.sub(r"[^a-z0-9]+", "_", name)

    return name.strip("_")


global_labels = Counter()

global_rows = 0

global_invalid_rows = 0

reference_header = None

schema_mismatches = []

header_length_comparisons = 0

header_length_mismatches = 0


print("=" * 65)
print("CICIDS2017 - DATASET INSPECTION")
print("=" * 65)

print("Dataset path:", RAW_PATH)

print("CSV files:", len(files))


for file in files:

    print("\n" + "=" * 65)

    print("FILE:", file.name)

    labels = Counter()

    timestamp_samples = []

    rows = 0

    invalid_rows = 0

    with file.open(
            encoding="utf-8-sig",
            errors="replace",
            newline=""
    ) as f:

        reader = csv.reader(f)

        header = [
            normalize_column(c)
            for c in next(reader)
        ]

        duplicates = {
            name: count
            for name, count in Counter(header).items()
            if count > 1
        }

        print("Columns:", len(header))

        print("Duplicate columns:", duplicates)

        if reference_header is None:

            reference_header = header

        elif header != reference_header:

            schema_mismatches.append(file.name)

        label_index = header.index("label")

        timestamp_index = header.index("timestamp")

        duplicate_indices = [
            i for i, name in enumerate(header)
            if name == "fwd_header_length"
        ]

        for row in reader:

            rows += 1

            if len(row) != len(header):

                invalid_rows += 1

                continue

            label = row[label_index].strip()

            labels[label] += 1

            if len(timestamp_samples) < 5:

                timestamp_samples.append(
                    row[timestamp_index]
                )

            if len(duplicate_indices) == 2:

                first, second = duplicate_indices

                header_length_comparisons += 1

                if row[first].strip() != row[second].strip():

                    header_length_mismatches += 1

    global_rows += rows

    global_invalid_rows += invalid_rows

    global_labels.update(labels)

    print("Total records:", rows)

    print("Malformed records:", invalid_rows)

    print("Timestamp samples:", timestamp_samples)

    print("\nClass distribution:")

    for label, count in labels.most_common():

        print(f"  {label}: {count:,}")


print("\n" + "=" * 65)
print("GLOBAL DATASET SUMMARY")
print("=" * 65)

print("Total files:", len(files))

print("Total records:", f"{global_rows:,}")

print("Total malformed records:", global_invalid_rows)

print("Number of columns:", len(reference_header))

print("Schema mismatches:", schema_mismatches)

print("Distinct labels:", len(global_labels))

print(
    "Duplicate feature comparisons:",
    header_length_comparisons
)

print(
    "Duplicate feature mismatches:",
    header_length_mismatches
)


print("\nGLOBAL CLASS DISTRIBUTION")

valid_rows = global_rows - global_invalid_rows

for label, count in global_labels.most_common():

    percentage = count / valid_rows * 100

    print(
        f"{label:30s} "
        f"{count:10,} "
        f"{percentage:8.4f}%"
    )


normal = global_labels.get("BENIGN", 0)

attacks = valid_rows - normal


print("\nBINARY CLASS DISTRIBUTION")

print(
    f"BENIGN: {normal:,} "
    f"({normal / valid_rows * 100:.4f}%)"
)

print(
    f"NON-BENIGN: {attacks:,} "
    f"({attacks / valid_rows * 100:.4f}%)"
)

print("\nNORMALIZED SCHEMA")

for index, column in enumerate(reference_header, 1):

    print(f"{index:2d}. {column}")

print("\nDATASET INSPECTION COMPLETED")