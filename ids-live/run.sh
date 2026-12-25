#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
root=$PWD
run=${1:?Use bash ids-live/run.sh demo01}
[[ "$run" =~ ^[a-zA-Z0-9_-]+$ ]] || exit 2
export IDS_TRIGGER_SECONDS=${IDS_TRIGGER_SECONDS:-5}
export IDS_KAFKA_SERVERS=${IDS_KAFKA_SERVERS:-localhost:9092}
ref=${REDA_REF:-d57d169}
git rev-parse --verify "$ref^{commit}" >/dev/null
fs=$(hdfs getconf -confKey fs.defaultFS)
[[ "$fs" == hdfs://* ]] || { echo "Expected HDFS"; exit 1; }
export IDS_HDFS_BASE_PATH="${fs%/}/ids/live/$run"
hdfs dfs -ls "$fs/" >/dev/null
export IDS_LIVE_DIR="$root/runtime/ids-live/$run"
umask 077
mkdir -p "$IDS_LIVE_DIR"
if hdfs dfs -test -e "$IDS_HDFS_BASE_PATH/checkpoints" && [[ ! -e "$IDS_LIVE_DIR/base" ]]; then
  echo "Recovery requires original local mirror. Use a new run ID."; exit 1
fi
if [[ -e "$IDS_LIVE_DIR/base" ]]; then
  [[ "$(cat "$IDS_LIVE_DIR/base")" == "$IDS_HDFS_BASE_PATH" ]] || exit 1
fi
echo "$IDS_HDFS_BASE_PATH" > "$IDS_LIVE_DIR/base"
work=$(mktemp -d "$root/runtime/live-build-XXXXXXXX")
git archive "$ref" build.sbt project .jvmopts src/main | tar -xf - -C "$work"
mkdir -p "$work/models"
model=${IDS_MODEL_PATH:-models/best_pipeline}
if [[ -f "$model/manifest.json" ]]; then
  cp -R "$model" "$work/models/best_pipeline"
else
  git archive origin/feature/othmane-ml-kafka-analytics models/best_pipeline | tar -xf - -C "$work"
fi
cp "$work/models/best_pipeline/manifest.json" "$IDS_LIVE_DIR/manifest.json"
if [[ ! -f results/evaluation/model_comparison/validation.csv ]]; then git show origin/feature/othmane-ml-kafka-analytics:results/evaluation/model_comparison/validation.csv > "$IDS_LIVE_DIR/validation.csv" || echo "Validation unavailable"; fi
for name in AlertManager SecurityAggregations LiveIDS; do
  if find "$work/src/main" -name "$name.scala" | grep -q .; then echo "Already present: $name. Check REDA_REF."; exit 1; fi
  cp "ids-live/$name.scala" "$work/src/main/scala/"
done
echo "HDFS $IDS_HDFS_BASE_PATH | Local $IDS_LIVE_DIR | Build $work"
cd "$work"
exec sbt compile "runMain ids.live.LiveIDS"
