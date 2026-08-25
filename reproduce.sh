#!/usr/bin/env bash
# Regenerates every scenario in SIMULATOR.md's "Findings" section and prints the
# numbers quoted there.  If a finding and this script disagree, the script wins.
set -u
cd "$(dirname "$0")"
S=scenarios; mkdir -p $S

# The production compaction options from the ticket, plus the table's observed
# flush size.  Every command below uses exactly these.
OPTS="--set target_sstable_size=8GiB --set min_sstable_size=256MiB
      --set sstable_growth=0.3333333333333333 --set base_shard_count=4
      --flush-size 512MiB"
FIX="--set max_sstables_to_compact=512"

gen ()   { python3 ucs_sim.py gen $OPTS "$@" >/dev/null 2>&1; }
count () { python3 ucs_sim.py simulate $OPTS $FIX "$@" 2>/dev/null | grep 'sstable count' | sed 's/.*: *//'; }

echo "=============================================================="
echo "F1  Density decides everything: span sets the outcome"
echo "=============================================================="
gen -o $S/wide.json  --resident-total 2TiB --streamed-count 2000 --streamed-size 12MiB \
    --streamed-span 1/512 --streamed-size-jitter 0.4 --seed 7
gen -o $S/dense.json --resident-total 2TiB --streamed-count 2000 --streamed-size 12MiB \
    --streamed-span match --streamed-size-jitter 0.4 --seed 7
printf '  span=1/512 (partial segment out of sync), T4 : %s\n' "$(count --set scaling_parameters=T4 $S/wide.json)"
printf '  span=match (whole segment streamed),      T4 : %s\n' "$(count --set scaling_parameters=T4 $S/dense.json)"
printf '     pending on the stranded set: %s\n' \
  "$(python3 ucs_sim.py analyze $OPTS --set scaling_parameters=T4 $S/dense.json 2>/dev/null \
     | grep 'across all groups' | sed 's/.*: *//')"

echo
echo "=============================================================="
echo "F2  Compaction-group isolation can nullify the fix"
echo "=============================================================="
gen -o $S/split.json --resident-total 2TiB --streamed-count 2000 --streamed-size 12MiB \
    --streamed-span match --streamed-size-jitter 0.4 --streamed-repair-state repaired --seed 7
printf '  same group  (all unrepaired),   T4, T4, N : %s\n' "$(count --set scaling_parameters='T4, T4, N' $S/dense.json)"
printf '  split group (slivers repaired), T4, T4, N : %s\n' "$(count --set scaling_parameters='T4, T4, N' $S/split.json)"

echo
echo "=============================================================="
echo "F4  Partial drainage comes from density spread, not the trigger"
echo "=============================================================="
gen -o $S/uniform.json --resident-total 2TiB --streamed-count 2000 --streamed-size 12MiB \
    --streamed-span match --seed 7
printf '  size jitter 0.4, T4, T4, N : %s\n' "$(count --set scaling_parameters='T4, T4, N' $S/dense.json)"
printf '  uniform sizes,   T4, T4, N : %s\n' "$(count --set scaling_parameters='T4, T4, N' $S/uniform.json)"

echo
echo "=============================================================="
echo "F5  Band-edge results are not stable -- do not tune them"
echo "=============================================================="
for P in "T4, L16" "T4, L32" "T4, L64"; do
  printf '  %-10s : %s\n' "$P" "$(count --set scaling_parameters="$P" $S/dense.json)"
done

echo
echo "=============================================================="
echo "F6  UCS can report pending work while performing none"
echo "=============================================================="
python3 checks/pending_pathology.py

echo
echo "=============================================================="
echo "F7  Inserts + repair: full vs incremental"
echo "=============================================================="
gen -o $S/base.json --resident-total 2TiB --seed 7
W=(--ticks 200 --tick-seconds 60 --compaction-throughput 64
   --write-rate 20MiB --memtable-flush-threshold 1GiB
   --repair-every 5 --repair-segments 20 --repair-segment-span 1/512
   --repair-out-of-sync 0.01 --repair-duration 3)
row () {
  local out
  out=$(python3 ucs_sim.py simulate $OPTS $FIX "${W[@]}" --set "scaling_parameters=$2" \
        --repair-mode "$1" --repair-mismatch-span "$3" $S/base.json 2>/dev/null)
  printf '  %-12s %-11s %-10s count %-13s compactions %-6s pending %s\n' \
    "$1" "$2" "$4" \
    "$(echo "$out" | grep 'sstable count'   | sed 's/.*: *//')" \
    "$(echo "$out" | grep 'compactions run' | sed 's/.*: *//;s/ .*//')" \
    "$(echo "$out" | grep 'pending (est'    | sed 's/.*) *//')"
}
printf '  %-12s %-11s %-10s %s\n' mode params mismatch result
for MODE in full incremental; do
  row $MODE "T4"        1.0  scattered
  row $MODE "T4, T4, N" 1.0  scattered
  row $MODE "T4"        0.01 clustered
  row $MODE "T4, T4, N" 0.01 clustered
done

echo
echo "=============================================================="
echo "F8  Is the incremental backlog throughput-bound or structural?"
echo "=============================================================="
for TP in 64 256 1024 0; do
  out=$(python3 ucs_sim.py simulate $OPTS $FIX "${W[@]}" --set "scaling_parameters=T4, T4, N" \
        --repair-mode incremental --compaction-throughput $TP $S/base.json 2>/dev/null)
  printf '  throughput %-10s count %-13s pending %s\n' \
    "$([ "$TP" = 0 ] && echo unlimited || echo ${TP}MiB/s)" \
    "$(echo "$out" | grep 'sstable count' | sed 's/.*: *//')" \
    "$(echo "$out" | grep 'pending (est'  | sed 's/.*) *//')"
done

echo
echo "=============================================================="
echo "F9  Compactor slots do not add bandwidth under a throughput cap"
echo "=============================================================="
CW=(--ticks 200 --tick-seconds 60 --write-rate 20MiB
    --repair-mode full --repair-every 5 --repair-segments 20
    --repair-out-of-sync 0.01 --repair-mismatch-span 0.01
    --set "scaling_parameters=T4, T4, N")
printf '  %-6s %-9s %-13s %-9s %-11s %s\n' slots tput count pending slots_busy longest
for CC in 1 2 4 8; do
  for TP in 64 256; do
    out=$(python3 ucs_sim.py simulate $OPTS $FIX "${CW[@]}" \
          --compaction-throughput $TP --concurrent-compactors $CC $S/base.json 2>/dev/null)
    printf '  %-6s %-9s %-13s %-9s %-11s %s\n' "$CC" "${TP}MiB/s" \
      "$(echo "$out" | grep 'sstable count' | sed 's/.*: *//')" \
      "$(echo "$out" | grep 'pending (est'  | sed 's/.*-> *//')" \
      "$(echo "$out" | sed -n 's/.*slots busy \([0-9]*%\).*/\1/p')" \
      "$(echo "$out" | sed -n 's/  longest single compaction: \([^ ]*\) .*/\1/p')"
  done
done
