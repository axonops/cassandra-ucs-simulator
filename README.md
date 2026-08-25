# UCS compaction simulator

A Python port of the Cassandra 5.0 Unified Compaction Strategy, with a
generator for synthetic SSTable metadata, an insert/repair workload model, and
a browser viewer — so compaction-parameter changes can be tested offline
instead of in production.

Nothing to install. Python 3.8+, standard library only, no dependencies, no
build step.

```bash
python3 tests.py          # 229 checks validating the port
python3 ucs_sim.py --help
```

- **This file** is the how-to.
- **[SIMULATOR.md](SIMULATOR.md)** covers how faithful the port is, what it has
  found, and — importantly — what it does *not* model. Read the modelling
  limits there before quoting a number at anyone.

## The five commands

| Command | Purpose |
| --- | --- |
| `gen` | Build a synthetic SSTable set and write it as JSON |
| `analyze` | Show the levels, shards, overlaps and next pick UCS sees |
| `simulate` | Run compaction — to quiescence, or as a timed workload |
| `sweep` | Compare parameter variations against the same input |
| `serve` | Explore a run in the browser |

Every command takes the same options for *where the parameters come from*
(`--schema`, `--set`), *what the node looks like* (`--local-ranges`, `--nodes`,
`--flush-size`) and `--seed`.

## A worked example

Build a 2 TiB node carrying a backlog of repair-streamed SSTables, ask UCS what
it makes of it, then try a parameter change against it. Every output below is
verbatim from these commands.

```bash
python3 ucs_sim.py gen --schema examples/table.cql --flush-size 512MiB \
  -o state.json --resident-total 2TiB --streamed-count 2000 \
  --streamed-size 12MiB --streamed-span match --streamed-size-jitter 0.4 --seed 7
```

Now ask what UCS sees under the table's current `T4`:

```bash
python3 ucs_sim.py analyze --schema examples/table.cql --flush-size 512MiB \
  --set scaling_parameters=T4 state.json
```

```
group unrepaired dir=0 -- pending 0
  level W    T    F     min density  max density  sstables  overlap
  5     2    4    4         397 GiB     1.55 TiB       444        2
  6     2    4    4        1.55 TiB      6.2 TiB      1620        3
  next pick: NONE -- UCS considers this group fully compacted

estimated pending compactions across all groups (nodetool compactionstats): 0
```

That is the whole diagnosis in four numbers: 1,620 files sitting at overlap 3
against a threshold of 4, nothing pending, nothing to do. **Stranded, not
backlogged** — waiting will not help, because UCS has no work queued.

`simulate` confirms it by running compaction until there is nothing left:

```bash
python3 ucs_sim.py simulate --schema examples/table.cql --flush-size 512MiB \
  --set scaling_parameters=T4 state.json
```

```
sstable count:      2064 -> 2064
pending (estimated) 0 -> 0
compactions run:    0  (0 sstables read)
```

Zero compactions. Now try some alternatives against the same input:

```bash
python3 ucs_sim.py sweep --schema examples/table.cql --flush-size 512MiB state.json \
  --vary "scaling_parameters=T4;T4, T4, N;N"
```

```
scaling_parameters  sstables      pending  max_ovl  compactions  WA      streamed_left
T4                  2064->2064    0        3        0            0.00x   2000
T4, T4, N           2064->506     0        1        64           1.00x   442
N                   2064->818     0        1        66           0.99x   751
```

Lowering the upper-tier trigger to 2 drains it. `streamed_left` is the honest
part: 442 of the 2,000 arrivals survive even so, because streamed sizes vary and
a density band edge cuts through the spread.

Finally, watch it happen:

```bash
python3 ucs_sim.py serve --schema examples/table.cql --flush-size 512MiB \
  --set scaling_parameters='T4, T4, N' --set max_sstables_to_compact=512 \
  state.json --drain
```

## Setting UCS options

Every UCS table option is settable on any subcommand with repeatable `--set`,
which overrides both the schema and a state file:

```
--set scaling_parameters='T4, T4, N'   --set target_sstable_size=8GiB
--set min_sstable_size=256MiB          --set base_shard_count=4
--set sstable_growth=0.3333333333333333 --set max_sstables_to_compact=512
--set flush_size_override=2MiB         --set overlap_inclusion_method=TRANSITIVE
--set expired_sstable_check_frequency_seconds=600
--set unsafe_aggressive_sstable_expiration=false
--set survival_factors=1.0             # fixed at 1 in Cassandra; a knob here
```

Precedence throughout is **state file < `--schema` < `--set` < sweep values**:
the more explicit source wins.

Options are validated as Cassandra validates them, so the same things are
rejected: an explicitly supplied `flush_size_override` below 1MiB (absence
means zero, but an explicit `0MiB` is invalid), a non-positive expiry
frequency, a non-boolean flag, an unknown overlap method, a zero base shard
count, and a `min_sstable_size` at or above 70% of the target. State files
round-trip the complete option set — reloading one never silently reverts an
option to its default.

Node topology is set with `--local-ranges whole` (default) or
`--local-ranges vnodes:16[:owned_fraction]`.

**`--flush-size` matters more than it looks.** The table's observed
`flushSizeOnDisk` sets the base of the density hierarchy and therefore every
level boundary above it. Cassandra has no fixed default: before the first flush
the metric is unknown and `getBaseSstableSize` falls back to a 1MiB floor,
after which it is the table's own measurement. Leaving it unset here reproduces
the 1MiB floor and prints a warning. Supply the real value from the affected
table before trusting any level assignment.

Sizes are parsed exactly as `FBUtilities` does, which means `1GB` is
1,000,000,000 bytes and `1GiB` is 1,073,741,824; the trailing `B` is mandatory
and prefixes are case-sensitive (`100mB` is 100 milli-bytes). This is
deliberate, so pasting real CQL options in gives real results.

## Starting from a real schema

Rather than retyping compaction options as flags, hand any subcommand the
table's CQL. `--schema` takes a file, `-` for stdin, or a literal statement, and
reads `DESCRIBE TABLE` output as-is:

```bash
cqlsh -e "DESCRIBE TABLE demo.records_by_id" > table.cql
python3 ucs_sim.py analyze --schema table.cql --flush-size 512MiB state.json
```

It takes the `compaction` map, refuses tables using any other strategy rather
than quietly substituting UCS, and flags schema settings that affect results but
are not modelled — `default_time_to_live`, `gc_grace_seconds=0`,
`memtable_flush_period_in_ms`, and compression (a reminder that every size here
is on-disk bytes). `--table ks.name` picks one when the file defines several.

If the schema includes the `CREATE KEYSPACE`, `--nodes N` turns its replication
factor into the node's share of the ring — RF/N spread over `--num-tokens`×RF
vnode ranges:

```
note: RF 3 over 12 nodes -> this node owns 0.250 of the ring in 48 ranges
```

An explicit `--local-ranges` overrides that, and a state file's own ranges
always win, since they describe how its data was laid out.

## Generating SSTables

`gen` writes a JSON file of SSTable metadata — token range, on-disk length,
`token_space_coverage`, timestamps, origin — in the spirit of
`sstablemetadata` output. It builds three populations:

- **resident** (`--resident-total`): already-compacted data, laid out
  shard-aligned at the shard count UCS itself would pick for that density.
  `--resident-bands 0.9,0.07,0.03` spreads it over several density bands and
  `--runs-per-band` adds overlapping runs.
- **streamed** (`--streamed-count`, `--streamed-size`, `--streamed-span`):
  repair-delivered tables spanning arbitrary, *non*-shard-aligned token ranges.
- **flushed** (`--flush-count`, `--flush-size-bytes`): memtable flushes, split
  at the flush-time shard count like `createSSTableMultiWriter` does.

`--streamed-span` accepts `0.002`, `1/512`, `0.2%`, `vnode`, or `match`.
**`match` is the important one**: it sizes the span so the streamed table has
the same density as the resident data — the physically consistent case where
repair streamed everything in the segment. `--streamed-align shard` produces a
boundary-aligned control group.

`--streamed-mode` picks the streaming path, which decides the bounds:

- `entire` (default) — zero-copy entire-SSTable streaming. The receiver keeps
  the sender's components, so bounds and `token_space_coverage` are the
  sender's.
- `partial` — the deserialise-and-rewrite path. The receiver writes through
  `RangeAwareSSTableWriter`, which uses the table's own multi-writer; for UCS
  that is `ShardedMultiWriter`, so arrivals are split at the receiver's
  flush-time shard boundaries (taken from the raw observed flush density, as
  `createSSTableMultiWriter` does) rather than landing as one arbitrary file.

**`--streamed-mode` is a scenario assumption, not something the simulator
derives.** Cassandra decides per source SSTable: entire-SSTable streaming is
used when the requested transfer sections contain the whole source file
(`CassandraOutgoingFile.computeShouldStreamEntireSSTables`), otherwise the
partial path. This generator models neither the sender's SSTables nor that
containment test, so you are asserting which path applied. The narrow zero-copy
population is realistic — it is what a sender-side narrow SSTable wholly inside
the requested ranges produces — but how common it is on a given cluster needs
streaming metrics, logs, or sender-side metadata to establish. Note also that
for a 128MiB flush density with `min_sstable_size=256MiB` the receiver's shard
grid is a single shard, so both modes produce the same layout; the distinction
only bites for streams crossing several receiver shard boundaries.

## Compaction groups

Cassandra does not hand every SSTable of a table to one UCS instance.
`CompactionStrategyManager` routes them to separate strategy instances by
repair status and data directory, with pending-repair SSTables split further by
session. **Two SSTables in different groups can never compact together**, no
matter what the scaling parameters say. Every command groups first and runs UCS
per group; `analyze` prints the groups it found.

Generated SSTables carry `--resident-repair-state`, `--streamed-repair-state`
and `--flush-repair-state` (`unrepaired`, `repaired`, `pending`, `transient`),
`--streamed-repair-sessions`, and `--data-directories`.

Repair state is static in a snapshot, but a workload can move it:
`--repair-duration N` promotes pending SSTables to repaired N ticks after
their session first appears and drops successful transient ones, the way
`CompactionStrategyManager` handles repair completion before any normal
compaction. This matters because promotion moves an SSTable into a *different*
compaction group.

## Running compactions

`simulate` has two modes.

**Drain to quiescence** (no `--ticks`) takes a fixed snapshot and compacts until
UCS has nothing left to do. This is the direct test of whether a set of
SSTables is *stranded* — UCS declines to compact it — or merely *backlogged*.
A stranded set is still there when the command returns.

```bash
python3 ucs_sim.py simulate --schema table.cql --flush-size 512MiB state.json
```

```
sstable count:      2064 -> 506
pending (estimated) 64 -> 0
compactions run:    64  (1623 sstables read)
bytes read/written: 2.02 TiB / 2.02 TiB   write amplification 1.00x

original sstables never compacted (stranded):
  streamed      442
```

**Timed workload** (`--ticks N`) runs a clock instead: inserts accumulate,
repair sessions fire, and compaction is rate-limited against a shared budget.

```bash
python3 ucs_sim.py simulate --schema table.cql --flush-size 512MiB state.json \
  --ticks 600 --tick-seconds 300 --compaction-throughput 128 \
  --concurrent-compactors 4 --write-rate 37KiB \
  --repair-mode full --repair-every 4 --repair-segments 1 \
  --series counts.csv --compaction-log compactions.csv
```

| Option | Meaning |
| --- | --- |
| `--ticks`, `--tick-seconds` | How long to run, and how much time a tick represents |
| `--compaction-throughput` | MiB/s, shared globally as Cassandra's rate limiter is |
| `--concurrent-compactors` | How many compactions may run at once |
| `--merge-yield` | Output bytes per input byte; below 1.0 models purged data |
| `--series FILE` | CSV of `step,live_sstables,pending` |
| `--compaction-log FILE` | CSV of every compaction: when, how long, how much it read |
| `-o FILE` | Write the final SSTable set, so it can be analysed or served |

Read the utilisation line to tell which constraint you are against — slots near
100% with the budget spent means add bandwidth; slots at 45% with a backlog
means add compactors:

```
compactor slots busy 78% of the time; throughput budget used 92%
```

## Comparing parameters

`sweep` runs the same input through a grid of option values. Values are
separated by semicolons, because scaling parameters contain commas:

```bash
python3 ucs_sim.py sweep --schema table.cql --flush-size 512MiB state.json \
  --vary "scaling_parameters=T4;T4, T4, N;N" \
  --vary "target_sstable_size=2GiB;8GiB" --csv results.csv
```

```
scaling_parameters  sstables      pending  max_ovl  compactions  WA      streamed_left
T4                  2064->2064    0        3        0            0.00x   2000
T4, T4, N           2064->506     0        1        64           1.00x   442
N                   2064->818     0        1        66           0.99x   751
```

`--vary` is repeatable and the grid is the cartesian product. Invalid
combinations are reported in the row rather than aborting the sweep.

## Inserts and repair

`simulate --ticks N` runs a workload rather than draining a fixed snapshot. It
models the three things that actually create SSTables:

- **inserts** — `--write-rate 20MiB` (per second) fills a memtable that flushes
  at `--memtable-flush-threshold`, split at the shard count
  `createSSTableMultiWriter` would use for the observed flush density.
- **repair** — `--repair-every`, `--repair-segments`, `--repair-segment-span`.
  Each session flushes the memtable first, as Cassandra snapshots before
  repairing, so a schedule of many small sessions produces a stream of small
  forced flushes (`--no-repair-flush` turns that off to isolate the effect).
- **what repair streams** — `--repair-out-of-sync` is the fraction of a
  segment's data that was mismatched. Segment *size* is then derived from the
  data actually living in that token range, so density is physically consistent
  rather than guessed.

`--repair-mismatch-span` decides the density of what arrives, and therefore
whether it strands. Mismatched rows scattered across the whole segment (`1.0`,
the default) produce an arrival `out_of_sync` times *less* dense than the
resident data, which lands well below it in the hierarchy and compacts
normally. Clustered mismatches — set it equal to `--repair-out-of-sync` — produce
an arrival as dense as the data it came from, which lands in the residents'
band. Same bytes, opposite outcome.

### Compaction time and concurrency

Compaction is not instantaneous in workload mode. `--compaction-throughput`
(MiB/s) is a **global** budget, exactly as Cassandra's rate limiter is global,
and `--concurrent-compactors` bounds how many run at once. A started compaction
holds its inputs — they are excluded from selection the way Cassandra excludes
`getCompacting()` — and consumes budget across as many ticks as its input size
needs. So a compaction takes longer both the more it has to read *and* the more
neighbours it is sharing the limiter with.

Every completed compaction is timed. `simulate` prints durations bucketed by
how much was read, and `--compaction-log FILE` dumps one CSV row per
compaction (start tick, finish tick, seconds, bytes read, inputs, outputs,
level, group):

```
compaction durations (131 completed, 2 concurrent slots, 60s per tick):
  input size  count       median      longest  median read    outputs
  1-8GiB        123         2.0m         5.0m     2.93 GiB          2
  8-64GiB         7        11.0m        11.0m     20.2 GiB          2
  >= 64GiB        1        42.0m        42.0m     96.8 GiB          3
  longest single compaction: 42.0m reading 96.8 GiB from 23 sstables (level 10, ...)
  compactor slots busy 78% of the time; throughput budget used 92%
```

Slot and throughput utilisation tell you which of the two is binding: slots
busy near 100% with the budget underused means you are slot-bound, the reverse
means you are bandwidth-bound.

### Repair modes

`--repair-mode full` leaves everything unrepaired, so the whole table stays in
one compaction group.

`--repair-mode incremental` models the real bookkeeping: participating SSTables
move to pending-repair for the session, which for a partially-covered SSTable
means **anticompaction** — it is split into the covered part (pending) and the
uncovered remainder (still unrepaired). On completion (`--repair-duration`) the
pending set becomes repaired, moving it into a different compaction group from
any unrepaired data it overlaps. `--no-anticompaction` isolates the splitting
from the group change; `--repair-transient` models transient replicas, whose
data is dropped on success.

## The viewer

`serve` opens the run in a browser: a canvas map with token position across and
density down, which is the geometry UCS actually works in. Each band is a level
labelled with its threshold and shard count, and vertical position inside a band
is exact density, so files sitting near a band edge are visible as such.

![The viewer with a compaction selected](docs/images/scope-compaction.png)

Above, a drain in progress. The selected compaction reads 32.3 GiB from twenty
inputs -- one 32 GiB resident plus nineteen repair slivers of 10-16 MiB -- and
writes a single output. Its inputs are ringed and everything else is dimmed, so
you can see exactly where those slivers sat on the resident. Resident SSTables
tile their band edge to edge; the slivers are the narrow marks on top of them.

When compaction is masked, the map says so rather than leaving you to work it
out from a zero that should not be zero:

![The masking banner](docs/images/scope-masked.png)

That node has seven pending compactions and is performing none. `L0` holds three
files against a threshold of four -- no work of its own -- but it claims the
highest overlap, so it suppresses every other level's pick.

```bash
# what does UCS see right now, and what would it do next?
python3 ucs_sim.py serve --schema table.cql --flush-size 512MiB state.json

# watch a backlog drain, one frame per compaction
python3 ucs_sim.py serve --schema table.cql --flush-size 512MiB state.json --drain

# record a whole workload and scrub through it
python3 ucs_sim.py serve --schema table.cql --flush-size 512MiB state.json \
  --ticks 200 --tick-seconds 60 --compaction-throughput 64 \
  --write-rate 20MiB --repair-mode incremental --repair-every 5 \
  --repair-segments 20 --repair-out-of-sync 0.01 --recording run.json
```

Each band is a density level labelled with its threshold and shard count;
vertical position inside a band is exact density, so files sitting near a band
edge are visible as such. Resident SSTables tile their band edge to edge and
repair slivers sit inside them. Selecting a compaction rings its inputs, ghosts
its outputs, and dims everything else. When compaction is masked — a band below
its own threshold holding the highest overlap — a banner names the band and
says how many pending compactions are being suppressed.

Colour by origin, group, level, size or age; pin the shard grid to a band, the
top band or a selected file's own density; filter origins and groups; scroll to
zoom the token axis. The strips below carry compactions by slot and the live
count against pending. `--recording FILE` saves the event log for later.

**Playback steps, it does not animate.** Play advances one frame every 220ms and
repaints; there is no tweening, so a compaction's inputs vanish and its output
appears in the same repaint with nothing linking them. Redrawing is not the
constraint — measured on the worst case (2,800 live SSTables, 26 compaction
groups, 120 ticks) a repaint takes 4.3ms median and 9.9ms at p99, inside a
single 60Hz frame. Canvas 2D composites atomically, so there is no flicker or
tearing.

The **Lanes** control decides whether the picture holds still. `stable` (the
default) reserves a slot for every (group, band) pair the run ever populates, so
the canvas keeps one height throughout and nothing shifts under the cursor —
measured at zero resizes across 120 ticks. `compact` shows only what is
populated right now, a quarter of the height, but changes it on 53% of steps,
shoving content up and down as groups come and go. Groups are ordered by how
many frames they hold files for, so `unrepaired` and `repaired` sit at the top
and short-lived pending-repair sessions fall below them.


## Tests and reproduction

```bash
python3 tests.py        # 229 checks: port fidelity, units, grouping, server, viewer data
./reproduce.sh          # regenerates every number quoted in SIMULATOR.md
```

`tests.py` validates the port against invariants and the worked examples in
Cassandra's own Javadoc — the `sstable_growth` table, `Bucket.constructPick`'s
55-SSTable example, `Overlaps.constructOverlapSets`' A/B/C/D case — as well as
compaction-group isolation, `FBUtilities` size parsing, and the HTTP endpoints.

`reproduce.sh` builds each scenario from scratch and prints the figures the
findings quote. Where the script and the prose disagree, the script is right.

## Layout

```
ucs_sim.py          entry point
ucs/
  units.py          FBUtilities size and percent parsing
  model.py          SSTable, token constants, compaction-group routing
  overlaps.py       Overlaps.java
  controller.py     Controller.java -- options, density bands, shard counts
  shards.py         ShardManager / ShardTracker
  strategy.py       UnifiedCompactionStrategy -- levels, buckets, picks
  simulate.py       running picks: sharded output, drain and timed workload
  workload.py       inserts, repair sessions, anticompaction, promotion
  generate.py       synthetic SSTable populations
  schema.py         CQL schema reader
  record.py         event-log recordings for the viewer
  server.py         stdlib HTTP server
  viewer.html       the browser viewer
tests.py            229 checks
reproduce.sh        regenerates the findings
checks/             standalone demonstrations of specific UCS behaviours
examples/           a sample CQL schema
docs/images/        screenshots used above
```

## Licence

Apache License 2.0. The modules under `ucs/` are a Python transcription of the
Unified Compaction Strategy from Apache Cassandra's `cassandra-5.0` branch — see
[NOTICE](NOTICE) for the list of source classes. Apache Cassandra is a trademark
of The Apache Software Foundation; this project is not affiliated with or
endorsed by the ASF.
