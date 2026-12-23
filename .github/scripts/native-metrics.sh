#!/usr/bin/env bash
# Advisory only. Keep host details and local paths out of uploaded metrics.
set -euo pipefail
rid=${1:?expected Linux RID}
publish="$RUNNER_TEMP/native-aot/$rid"
metrics="$RUNNER_TEMP/metrics.json"
work=$(mktemp -d "$RUNNER_TEMP/benchmark.XXXXXXXX")
trap 'rm -rf "$work"' EXIT

dotnet run --file tests/benchmarks/startup.cs -c Release -- \
  --target native --broker "$publish/ServiceBusLite.Native" \
  --cases memory --samples 5 --idle-ms 1000 --output "$work/startup.json"
jq -e --arg rid "$rid" --argjson sqlite "$(stat -c %s "$publish/libe_sqlite3.so")" '
  .cases[0].summary as $s |
  select($s.firstAmqpMs.count == 5 and $s.idleProcessRssBytes.count == 5) |
  {schema: 1, rid: $rid, firstAmqpMs: $s.firstAmqpMs.median,
   idleMiB: ($s.idleProcessRssBytes.median / 1048576),
   executableMiB: (.artifact.brokerBytes / 1048576),
   payloadMiB: ((.artifact.brokerBytes + $sqlite) / 1048576)}
' "$work/startup.json" > "$work/current.json"
mv "$work/current.json" "$metrics"

# Only compare with an earlier successful main push, never a PR or manual run.
baseline=null
run=$(gh run list --workflow native-aot.yml --branch main --event push --status success \
  --json databaseId --jq "map(select(.databaseId < $GITHUB_RUN_ID))[0].databaseId // empty" || true)
if [[ $run =~ ^[0-9]+$ ]] &&
   gh run download "$run" --name "metrics-$rid" --dir "$work/previous" &&
   previous=$(jq -ce --arg rid "$rid" 'select(.schema == 1 and .rid == $rid)' "$work/previous/metrics.json"); then
  baseline=$previous
fi

{
  echo "### Native AOT · $rid (advisory)"
  echo "In-memory queue, five launches, one second idle. Lower is better."
  if [[ $baseline == null ]]; then
    echo "No comparable main push available."
  else
    echo "Compared with [run $run]($GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$run)."
  fi
  echo
  echo '| Metric | Current | Previous | Change |'
  echo '|---|---:|---:|---:|'
  jq -r --argjson base "$baseline" '
    def fmt: (. * 100 | round) / 100;
    def row($label; $key):
      .[$key] as $v | $base[$key] as $b |
      if ($b | type) == "number" and $b > 0 then
        "| \($label) | \($v | fmt) | \($b | fmt) | \(if $v > $b then "+" else "" end)\((($v/$b - 1)*100) | fmt)% |"
      else "| \($label) | \($v | fmt) | — | — |" end;
    row("Median first AMQP (ms)"; "firstAmqpMs"),
    row("Median idle RSS (MiB)"; "idleMiB"),
    row("Executable (MiB)"; "executableMiB"),
    row("Executable + SQLite (MiB)"; "payloadMiB")
  ' "$metrics"
} >> "$GITHUB_STEP_SUMMARY"
