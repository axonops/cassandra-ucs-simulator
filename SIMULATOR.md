# UCS compaction simulator

How faithful the port is, what it has found, and what it does not model.
**[README.md](README.md) is the how-to** — installing nothing, the five
commands, and every option.

The port is derived from the `cassandra-5.0` branch, not from behaviour
guesses. These files were transcribed method-for-method:

| Java | Python |
| --- | --- |
| `db/compaction/UnifiedCompactionStrategy.java` | `ucs/strategy.py` |
| `db/compaction/unified/Controller.java` | `ucs/controller.py` |
| `db/compaction/ShardManager.java`, `ShardManagerNoDisks.java`, `ShardTracker.java` | `ucs/shards.py` |
| `utils/Overlaps.java` | `ucs/overlaps.py` |
| `db/compaction/unified/ShardedMultiWriter.java`, `UnifiedCompactionTask.java` | `ucs/simulate.py` |
| `db/compaction/CompactionStrategyManager.java` (group routing) | `ucs/model.py` |
| `utils/FBUtilities.java` (size parsing) | `ucs/units.py` |

`python3 tests.py` runs 141 checks validating the port against invariants and
the worked examples in Cassandra's own Javadoc. The load-bearing ones:

- the `sstable_growth` example — 1TiB at a 1GiB target yields 1024 / 128 / 32 / 1
  SSTables for growth 0 / 0.333 / 0.5 / 1, and 4 / 128 / 64 at base shard count 4;
- `Bucket.constructPick`'s example — 55 overlapping SSTables pick 16 under `T4`
  (tiered) and 48 under `L4` (levelled);
- `Overlaps.constructOverlapSets`' example — A[0,4) B[2,8) C[6,10) D[1,9) gives
  exactly ABD and BCD;
- `NONE` / `SINGLE` / `TRANSITIVE` pulling 2 / 3 / 4 SSTables from a chain;
- level membership being strict (`density < level.max`), overlap ties preferring
  the lower level, and `max_sstables_to_compact` being ignored on the happy path
  but binding past the fanout.

Some fidelity is to behaviour that looks like a bug — see finding 8. Where
Cassandra is surprising, the port is surprising in the same way.

## What this was built to settle

Whether repair-streamed SSTables that accumulate are **stranded** (UCS declines
to compact them — a parameter change is needed) or **backlogged** (UCS will get
to them — waiting suffices). The two look identical in a file count and are
told apart by pending compactions, which `analyze` reports as UCS computes it,
the same number `nodetool compactionstats` shows.

```bash
PROD="--set scaling_parameters=T4 --set target_sstable_size=8GiB \
 --set sstable_growth=0.3333333333333333 --set base_shard_count=4 \
 --set min_sstable_size=256MiB"

python3 ucs_sim.py gen $PROD -o dense.json --resident-total 2TiB \
  --streamed-count 2000 --streamed-size 12MiB --streamed-span match --seed 7
python3 ucs_sim.py analyze $PROD dense.json
```

gives 2064 SSTables, **pending 0, next pick NONE** — stranded, not backlogged.
`simulate` confirms it runs zero compactions. Sweeping the fix:

```bash
python3 ucs_sim.py sweep $PROD --set max_sstables_to_compact=512 dense.json \
  --vary "scaling_parameters=T4;T4, T4, N;T4, N;N;T4, L32"
```

## Findings so far

**Run `./reproduce.sh` to regenerate every number below.** It builds each
scenario from scratch and prints the figures quoted here; where the script and
this text disagree, the script is right. All of it is specific to the scenario
parameters used — a 2TiB node, 12MiB repair arrivals, and the ticket's
compaction options with a 512MiB observed flush size.

Finding 5 is a correction to an earlier version of this document.

1. **Density decides everything, and density is size ÷ token span.** A 12MiB
   sliver over `1/512` of the ring has density 6GiB, lands mid-hierarchy, and
   compacts normally under plain `T4`. The same 12MiB over a span `match`ing
   the resident density lands in the residents' top band, where overlap is 3
   against a threshold of 4, and nothing moves at all — 2064 SSTables, pending
   0, zero compactions. Both are realistic; which one a cluster has depends on
   how much of each repair segment was actually out of sync. **Check
   `sstablemetadata` for the real span before assuming either.**
2. **Compaction-group isolation can nullify the fix entirely.** With residents
   and slivers both unrepaired, `T4, T4, N` drains 2064 → 506. With the
   slivers arriving *repaired* while the resident bulk is unrepaired — what
   incremental repair produces — the same setting manages 2064 → 2052 and 12
   compactions. The two populations sit in different strategy instances and
   never meet. **Any claim that `N` will absorb slivers into residents is
   conditional on both being in the same group.** (An earlier version of this
   document reported "zero compactions, count climbing to 464" here; that came
   from a cruder model with no inserts and no anticompaction. Findings 9 and 10
   supersede it.)
3. **A trigger of 2 does fix the stranded case within a group**, taking it from
   zero compactions to a full drain. But only for slivers landing in the same
   density band as the residents.
4. **Partial drainage is caused by density spread, not by the trigger.** With
   streamed sizes varying ±40%, band edges cut through the spread and
   `T4, T4, N` leaves 442 of 2000 behind; with uniform sizes the same setting
   drains all 2000.
5. **Do not tune band edges.** An earlier version of this document reported
   that `T4, L32` fully drained a scenario where `T4, L16` and `T4, L64` did
   not. After correcting the token-clamping and flush-size defects, the result
   inverted: `L16` and `L64` drain, `L32` does not. Which side of a band edge a
   sliver falls on is arbitrary and moves under small modelling changes, so it
   is not a lever to tune. The trigger is; the edges are not.
6. **The cost of a trigger of 2 is the batching it prevents.** Absorbing a
   sliver rewrites the whole resident SSTable it sits on — 32GiB at
   `target_sstable_size=8GiB` and `sstable_growth=0.333` on 2TiB. Draining an
   existing 2000-file backlog is cheap (1.00x write amplification) because
   `TRANSITIVE` overlap inclusion pulls every sliver on a resident into one
   rewrite. Steady state is not: with compaction unthrottled, `N` fires on the
   *first* sliver to land, so each arrival costs a full resident rewrite —
   5.42x write amplification and ~1.9GiB/s sustained in the 100-minute run,
   versus 0.16x when throttled to 64MiB/s (where the count grows to 440
   instead). **The amplification is set by how many slivers batch into each
   rewrite, which throughput headroom controls, not the parameters.** Confirm
   the real repair arrival rate before assuming the I/O is affordable.
7. **`max_sstables_to_compact` defaults to unlimited, not 32.** Cassandra's
   `Controller.fromOptions` defaults the option to `"0"`, which the constructor
   turns into `Integer.MAX_VALUE`; the Javadoc saying 32 is stale. The ticket
   draft in `README.md` advises dropping it "back to 32" after the drain — that
   is imposing a new restriction, not restoring a default, and the wording
   should be corrected before it goes out.

8. **UCS can report pending compactions while performing none.**
   `chooseCompactionPick` keeps the pick belonging to whichever level has the
   highest `maxOverlap` — and a level *below its own threshold* still sets
   `maxOverlap` while yielding a null pick. So it displaces a valid pick from
   another level. The pending estimate only counts levels at or above
   threshold, so the two disagree. Three SSTables sitting in a `T4` level
   (overlap 3, threshold 4) suppress a ready `N`-level compaction entirely,
   while `nodetool compactionstats` keeps reporting work outstanding. **This
   breaks the pending-based diagnostic in the ticket draft** — "pending ≈ 0
   means stranded, pending in the hundreds means backlogged" can give the wrong
   answer in both directions. It also means a mixed ladder like `T4, T4, N` has
   a wedging mode that uniform `N` does not.
9. **Under incremental repair the ALTER does not help, and mildly hurts.** With
   inserts at 20MiB/s and repair every 5 ticks over 200 ticks, full repair
   settles at 282–932 SSTables; incremental lands at 3127–4611. `T4, T4, N` is
   *worse* than plain `T4` there (4236 vs 3127 scattered, 4611 vs 4421
   clustered), because the lower trigger generates more work than the
   throughput can retire. The dominant driver is anticompaction fragmentation,
   which no scaling parameter addresses.
10. **That incremental floor is structural, not a throughput shortfall.**
    Raising compaction throughput from 64MiB/s to unlimited only takes the count
    from 4236 to 3142, where it stops. Anticompaction chops the 32GiB residents
    into segment-sized pieces (median 37MiB, median span 1/512) that are
    *adjacent but non-overlapping*, and UCS only ever compacts overlapping
    SSTables. Nothing merges them until overlapping repaired data happens to
    arrive. Buying I/O does not fix this; repairing in fewer, wider segments
    would reduce how finely the residents get cut.

11. **Compactor slots are not a bandwidth lever.** Under a global throughput
    cap, adding `concurrent_compactors` divides the same bandwidth into more,
    slower streams rather than retiring more work. At 64MiB/s this workload
    settles at 885 / 886 / 884 / 898 SSTables for 1 / 2 / 4 / 8 slots — no
    improvement — while the longest single compaction stretches from 26 minutes
    to 2.4 hours. Raising the throughput cap is what helps (885 → 736 at one
    slot going from 64 to 256MiB/s). If a node is I/O-bound, raising
    `concurrent_compactors` mostly buys longer-running compactions that hold
    their inputs locked for longer. (This model has no queue-depth effect, so
    it cannot show the case where more parallel streams extract more aggregate
    throughput from the hardware; see the limits below.)

12. **Full repair: the ALTER works, but only if compaction gets a slot.** With
    everything unrepaired — one compaction group, which is what full repair
    gives — `T4, T4, N` drains 2064 → 506 on a quiet node. Under ongoing writes
    it does not: at 8MiB/s ingest with two compactors it manages 2064 → 1337
    over ten simulated hours, with the slots busy only 45% of the time. That is
    *slot* starvation, not bandwidth: the low levels always hold the highest
    overlap so they always win the pick, and the top-band compaction that
    absorbs slivers never gets a slot. Raising `concurrent_compactors` to 4
    fixes it (2064 → 546), as does raising throughput to 512MiB/s (2064 → 538).
    This refines finding 11 rather than contradicting it — slots busy near 100%
    with the budget spent means add bandwidth; slots busy at 45% with a backlog
    means add slots.
13. **Masking is common under ingest, not a curiosity.** In a 300-tick run at
    20MiB/s, compaction was masked on **49% of ticks** — L0 93 times, L1 53
    times. `T4, T4, N` keeps threshold 4 at both, so whenever either holds two
    or three overlapping flushes it sits below its own threshold while claiming
    the highest overlap, and suppresses the top-band pick. A static test shows
    it cleanly: the same backlog drains to 506 with 0 or 1 flushes in L0, stalls
    at 1831 with 2, and does not move at all with 3.

14. **At their real insert rate the ALTER works; the binding constraint is
    repair, not writes.** 150 inserts/sec is 15–150 KiB/s depending on row size
    — three orders of magnitude below the rate at which ingest starves the
    drain. On a node doing only that, `T4, T4, N` takes 2064 → ~510. Turn
    continuous repair on and the picture changes completely: absorbing dense
    slivers into 32 GiB residents cost **12.4 TiB of rewriting for 202 GiB
    streamed — 61x amplification** — and at 128 MiB/s the node cannot keep up
    (count grows to 2212, pending 222, slots 100% busy). It needs ~512 MiB/s to
    drain (2064 → 554, slots 25% busy); 256 MiB/s roughly holds station.
15. **Widening repair segments is the cheaper lever, and it is worth 4x of
    throughput.** Holding compaction at 128 MiB/s and keeping the total repair
    coverage per session identical, only the segment width changes:

    | segments per session | final count | pending |
    | --- | --- | --- |
    | 20 x 1/512 | 2064 → 2212 | 222 |
    | 10 x 1/256 | 2064 → 1341 | 111 |
    | 4 x 1/102 | 2064 → 648 | 53 |
    | 1 x 1/26 | 2064 → **531** | 18 |

    Twenty times wider turns a configuration that falls behind into one that
    drains, at unchanged I/O. Wider segments carry proportionally more data, so
    the arrivals are *less* dense, land in lower bands, and compact with each
    other instead of each forcing a full resident rewrite. Raising throughput
    from 128 to 512 MiB/s buys the same outcome and costs four times the I/O.

16. **Over 30 days, plain `T4` clears the backlog on its own — slowly, and the
    result depends entirely on repair cadence.** At 150 inserts/sec with full
    repair on a ~7-day cycle and 128 MiB/s compaction:

    | day | `T4` (do nothing) | `T4, T4, N` (the ALTER) |
    | --- | --- | --- |
    | 0 | 2067 | 2067 |
    | 2 | 2225 | 593 |
    | 5 | 2441 (peak 2535) | 521 |
    | 15 | 659 | 527 |
    | 30 | 723 | 544 |

    `T4` rises for about a week, then falls and oscillates between roughly 650
    and 2500. It clears because a sweeping repair schedule revisits the same
    token ranges each cycle, so after about four cycles four slivers stack on
    one resident, overlap reaches 4, and the threshold is finally met. The ALTER
    reaches a steady ~520-580 within two days and holds it. **The cost is 23.9
    TiB written against 6.8 TiB — 3.5x the compaction I/O** (write amplification
    10.4x versus 3.0x). Neither is throughput-bound here: both leave the
    compactors 98% idle.

    Cadence decides everything. Repeat the same 30 days with repair covering the
    ring every ~2 hours instead of every ~7 days and `T4` never recovers — the
    count sawtooths between 1,900 and 6,400 on a rising trend (+67% over 10
    days), with compaction saturated and pending averaging 115. The same
    parameters, the same insert rate, opposite outcomes.

## Reading a run against the real cluster

The `--series` CSV from a timed run is `step,live_sstables,pending`, which is
the shape to compare against the cluster's own SSTable-count graph. The two
lines together are the diagnosis:

- **Count rising, pending pinned at 0** — stranding. UCS has no work queued and
  waiting will not help; the parameters have to change.
- **Count rising, pending in the hundreds** — a throughput shortfall. The work
  is queued and compaction cannot get through it.
- **Count rising, pending 0, and a level below its own threshold holding the
  highest overlap** — masking (finding 8). UCS is suppressing work it has
  identified. The viewer names the offending level.

See [README.md](README.md) for how to run one.

## Modelling limits

Read these before quoting a number at a customer.

- **Uniform data distribution.** Bytes are assumed spread evenly across each
  SSTable's token span, so a compaction's output splits across shards in
  proportion to token coverage. Real partition-size skew will shift individual
  output sizes. Cassandra switches writers when a real partition key crosses a
  boundary and emits nothing for a shard with no rows, so this approximation
  degrades for sparse SSTables and skewed token distributions.
- **No row overlap between inputs.** Output bytes equal input bytes; set
  `--merge-yield 0.8` to model overwrites or purged tombstones.
- **No expiration.** `maybeGetExpiredSSTables` is not ported — there are no
  TTLs or deletes in the table this was built for. Tables that rely on
  fully-expired-SSTable dropping will behave differently.
- **One shard set.** `ShardManagerNoDisks` only. `--data-directories` splits
  SSTables into the right *compaction groups*, but the shard grid is still the
  whole local range; true `ShardManagerDiskAware` boundaries would split local
  ranges per directory first. Simulate that as one run per disk.
- **Compaction timing is coarse.** Work is rate limited across ticks against a
  shared budget with `--concurrent-compactors` slots, and in-flight inputs are
  locked as Cassandra locks `getCompacting()`. But the budget is shared equally
  among active operations rather than modelling per-operation rates, and
  quiescence runs (`simulate` without `--ticks`) are serial and untimed.
- **No differential validation against a running Cassandra.** The suite checks
  invariants and the Java sources' own worked examples, not equivalent
  scenarios executed in Cassandra 5.0.9 and compared on level assignment,
  pending estimates, selected inputs, group routing and output shard counts.
  That would be the strongest possible validation and does not exist yet; it is
  a substantial separate piece of work.
- **Repair completion is instantaneous.** `--repair-duration` flips metadata at
  a tick boundary. Cassandra runs an actual repair-finished compaction task to
  promote or demote the SSTables, which consumes I/O and takes time. Failed
  sessions (pending back to unrepaired) are not modelled.
- **Repair segments are uniform and swept in order.** Real repair schedules
  vary segment size adaptively and retry failures. `--repair-random` places
  segments randomly instead, but neither is a real schedule.
- **Streamed rows are assumed new.** `--repair-out-of-sync` bytes are added as
  fresh data. Repair that re-streams rows the node already holds would not grow
  the dataset the way this models it, so keep the fraction realistic.
- **Shared throughput, not per-operation rates.** The tick budget is split
  equally among active compactions, and durations are measured to whole-tick
  granularity — use a smaller `--tick-seconds` if you need finer resolution.
  `simulate` without `--ticks` drains a snapshot serially and is untimed, so
  compaction durations are only reported in workload mode.
- **No queue-depth effect.** Aggregate throughput is a fixed budget regardless
  of how many compactions run, so the model cannot show more parallel streams
  extracting more bandwidth from the disks. That makes finding 11 a statement
  about a *capped* limiter, not about uncapped hardware.
- **No per-compaction fixed cost.** Opening files, building indexes and
  flushing metadata are ignored, so very small compactions look free.
- **Output spans are clipped to shard boundaries**, whereas a real writer's
  first/last keys sit just inside them. This makes simulated spans marginally
  wider and densities marginally lower than reality.
- **Timestamps are synthetic**, so the max-timestamp ordering that governs
  `pullOldestSSTables` reflects generation order, not a real write history.
