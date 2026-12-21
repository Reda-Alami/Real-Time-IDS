#!/usr/bin/env bash

set -euo pipefail

# Go to the project root.

PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"

cd "$PROJECT_ROOT"

fail() {
    echo "ERROR: $1" >&2
    exit 1
}

echo "========================================"
echo "REAL-TIME IDS - DATASET PREPARATION"
echo "========================================"

command -v java >/dev/null 2>&1 \
    || fail "Java is not installed."

command -v sbt >/dev/null 2>&1 \
    || fail "SBT is not installed."

mkdir -p runtime

# Verify an already prepared dataset.

if [[ "${1:-}" == "--verify-only" ]]; then

    echo "Verification mode: enabled"

else

    export IDS_RAW_DATA_PATH="${1:-${IDS_RAW_DATA_PATH:-data/raw}}"

    echo "Dataset source: $IDS_RAW_DATA_PATH"

    [[ -d "$IDS_RAW_DATA_PATH" ]] \
        || fail "Dataset directory not found."

    shopt -s nullglob

    csv_files=("$IDS_RAW_DATA_PATH"/*.csv)

    [[ "${#csv_files[@]}" -eq 8 ]] \
        || fail "Exactly 8 CICIDS2017 CSV files are expected."

    echo "CSV files found: ${#csv_files[@]}"

    # Protect existing generated data and models.

    for output in \
        data/processed/cleaned_intermediate.parquet \
        runtime/split_components.parquet \
        data/processed/split_staging.parquet \
        data/processed/train \
        data/processed/validation \
        data/processed/test \
        models/feature_preprocessing
    do

        if [[ -e "$output" ]]; then

            fail "Existing output: $output. Use --verify-only for an existing dataset."

        fi

    done

    echo "========== ENVIRONMENT =========="

    java -version

    df -h .

    echo "========== STEP 1: CLEANING =========="

    sbt "runMain ids.data.CleanedDatasetExport"

    echo "========== STEP 2: GRAPHX =========="

    sbt "runMain ids.data.GraphComponentBuilder"

    echo "========== STEP 3: DATASET SPLIT =========="

    sbt "runMain ids.data.DatasetSplitExport"

    echo "========== STEP 4: FEATURE PIPELINE =========="

    sbt "Test / runMain ids.features.FeaturePipelineTest"

fi

echo "========== STEP 5: REPRODUCIBILITY =========="

sbt "runMain ids.data.DatasetReproducibilityCheck"

REFERENCE="results/quality/reproducibility/reference.tsv"

GENERATED="runtime/dataset_fingerprints.tsv"

if [[ -f "$REFERENCE" ]]; then

    echo "Comparing with shared dataset reference..."

    diff -u "$REFERENCE" "$GENERATED" \
        || fail "Reproducibility mismatch detected."

    echo "Shared reference comparison: SUCCESS"

else

    echo "No shared reference found."
    echo "Local fingerprints generated successfully."

fi

echo "========================================"
echo "DATASET READY FOR MACHINE LEARNING"
echo "========================================"

du -sh \
    data/processed/train \
    data/processed/validation \
    data/processed/test \
    models/feature_preprocessing