#!/usr/bin/env python3
"""Validate the port against invariants and worked examples taken from the
Cassandra 5.0 source itself.  Run: python3 tests.py"""

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from ucs.controller import (Controller, UCSOptions, fanout_from_scaling_parameter,
                            parse_scaling_parameter, print_scaling_parameter,
                            threshold_from_scaling_parameter)
from ucs.generate import GenConfig, generate
from ucs.model import (MAX_TOKEN, MIN_TOKEN, RING_END, SSTable, clamp_token,
                       group_sstables)
from ucs.overlaps import construct_overlap_sets
from ucs.shards import ShardManager, vnode_ranges
from ucs.simulate import run_to_quiescence
from ucs.strategy import UnifiedCompactionStrategy
from ucs.units import parse_human_bytes

FAILURES = []


def check(name, got, want):
    if got != want:
        FAILURES.append("%s: got %r, want %r" % (name, got, want))
        print("  FAIL %-58s got %r want %r" % (name, got, want))
    else:
        print("  ok   %s" % name)


# 1. Scaling parameter parsing/printing (UnifiedCompactionStrategy).
print("scaling parameters")
for text, w in [("N", 0), ("T4", 2), ("T8", 6), ("L4", -2), ("L10", -8), ("-3", -3), ("5", 5)]:
    check("parse %s" % text, parse_scaling_parameter(text), w)
for w in range(-10, 11):
    check("roundtrip W=%d" % w, parse_scaling_parameter(print_scaling_parameter(w)), w)
# fanoutFromScalingParameter / thresholdFromScalingParameter
check("F(T4)", fanout_from_scaling_parameter(2), 4)
check("T(T4)", threshold_from_scaling_parameter(2), 4)
check("F(N)", fanout_from_scaling_parameter(0), 2)
check("T(N)", threshold_from_scaling_parameter(0), 2)
check("F(L4)", fanout_from_scaling_parameter(-2), 4)
check("T(L4)", threshold_from_scaling_parameter(-2), 2)

# 2. Overlaps.constructOverlapSets -- the example in its own Javadoc:
#    A[0,4) B[2,8) C[6,10) D[1,9) -> ABD, BCD
print("\noverlap sets (Overlaps javadoc example)")


class Item:
    def __init__(self, n, a, b):
        self.n, self.a, self.b = n, a, b

    def __repr__(self):
        return self.n


items = [Item("A", 0, 4), Item("B", 2, 8), Item("C", 6, 10), Item("D", 1, 9)]
sets = construct_overlap_sets(items, lambda x, y: x.a > y.b,
                              lambda x: (x.a, x.n), lambda x: (x.b, x.n))
check("overlap sets", [sorted(s, key=lambda z: z.n) for s in sets],
      [[items[0], items[1], items[3]], [items[1], items[2], items[3]]])

# 3. Controller.getNumShards -- the worked example in the SSTABLE_GROWTH javadoc:
#    "1TiB on the top density level, 1GiB target, base shard count 1:
#     growth 0 -> 1024 sstables, 0.333 -> 128, 0.5 -> 32, 1 -> 1"
print("\ngetNumShards (sstable_growth javadoc example, 1TiB / 1GiB target)")
one_tib = parse_human_bytes("1TiB")
for growth, base, want in [("0", 1, 1024), ("0.333", 1, 128), ("0.5", 1, 32), ("1", 1, 1),
                           ("1", 4, 4), ("0.333", 4, 128), ("0.5", 4, 64)]:
    c = Controller(UCSOptions(target_sstable_size="1GiB", sstable_growth=growth,
                              base_shard_count=base, min_sstable_size="0B"))
    check("growth=%s base=%d" % (growth, base), c.get_num_shards(one_tib), want)

# 4. min_sstable_size floor: below base*min, shard count drops below the base count.
print("\ngetNumShards min_sstable_size floor")
c = Controller(UCSOptions(target_sstable_size="1GiB", min_sstable_size="100MiB",
                          base_shard_count=4, sstable_growth="0.333"))
check("tiny density -> 1 shard", c.get_num_shards(parse_human_bytes("50MiB")), 1)
check("2x min -> 2 shards", c.get_num_shards(parse_human_bytes("200MiB")), 2)
check("above base*min -> base", c.get_num_shards(parse_human_bytes("1GiB")), 4)

# 5. Level density bands: max(0) = floor(baseSstableSize(F) * F * o), then *F each level.
print("\nlevel density bands")
c = Controller(UCSOptions(scaling_parameters="T4"), flush_size_bytes=parse_human_bytes("128MiB"))
sm = ShardManager()
base = c.get_base_sstable_size(4)
check("base sstable size", round(base), round((128 << 20) * (1 - 0.9 / 4)))
u = UnifiedCompactionStrategy(c, sm)
one = SSTable("x", MIN_TOKEN, RING_END - 1, 1 << 20, 1.0)
levels = u.form_levels([one])
check("max density of level 0", levels[0].max, float(int(base * 4)))

# 6. Bucket.constructPick -- happy path compacts everything, no cap applied.
print("\ncompaction pick sizing")
c = Controller(UCSOptions(scaling_parameters="T4", max_sstables_to_compact=2))
u = UnifiedCompactionStrategy(c, sm)
four = [SSTable("s%d" % i, MIN_TOKEN, RING_END - 1, 1 << 30, 1.0, max_timestamp=i)
        for i in range(4)]
pick, _, _ = u.get_next_compaction_pick(four)
check("count<=F ignores max_sstables_to_compact", len(pick), 4)

# ...but once past F, the cap binds.
ten = [SSTable("s%d" % i, MIN_TOKEN, RING_END - 1, 1 << 30, 1.0, max_timestamp=i)
       for i in range(10)]
pick, _, _ = u.get_next_compaction_pick(ten)
check("count>F applies cap (max(F, cap))", len(pick), 4)

# 7. Threshold gating: T4 needs 4 overlapping sstables, 3 is not enough.
print("\nthreshold gating")
c = Controller(UCSOptions(scaling_parameters="T4"))
u = UnifiedCompactionStrategy(c, sm)
three = [SSTable("s%d" % i, MIN_TOKEN, RING_END - 1, 1 << 30, 1.0, max_timestamp=i)
         for i in range(3)]
pick, pending, _ = u.get_next_compaction_pick(three)
check("3 overlapping under T4 -> no pick", pick, None)
check("3 overlapping under T4 -> pending 0", pending, 0)
c = Controller(UCSOptions(scaling_parameters="N"))
u = UnifiedCompactionStrategy(c, sm)
pick, _, _ = u.get_next_compaction_pick(three)
check("3 overlapping under N -> pick", len(pick), 3)

# 8. Non-overlapping sstables never compact, at any threshold.
print("\nnon-overlapping sets")
sm4 = ShardManager()
edges = sm4.boundaries(8)
disjoint = [SSTable("d%d" % i, edges[i] + 1, edges[i + 1], 1 << 30,
                    sm4.range_spanned_bounds(edges[i] + 1, edges[i + 1]), max_timestamp=i)
            for i in range(8)]
for params in ("T4", "N", "L4"):
    c = Controller(UCSOptions(scaling_parameters=params))
    u = UnifiedCompactionStrategy(c, sm4)
    pick, _, _ = u.get_next_compaction_pick(disjoint)
    check("disjoint under %s -> no pick" % params, pick, None)

# 9. Compaction conserves bytes and reduces overlap.
print("\ncompaction execution")
c = Controller(UCSOptions(scaling_parameters="T4", target_sstable_size="1GiB"))
res = run_to_quiescence(
    [SSTable("s%d" % i, MIN_TOKEN, RING_END - 1, 1 << 30, 1.0, max_timestamp=i)
     for i in range(8)], c, sm)
check("bytes conserved", res.final_bytes, res.initial_bytes)
check("reaches quiescence", res.stopped_reason, "quiescent")
check("overlap resolved", res.final_max_overlap <= 1, True)

# 10. Sharding: vnode local ranges reduce coverage and shard spans accordingly.
print("\nvnode local ranges")
smv = ShardManager(vnode_ranges(16, 0.5))
check("coverage", round(smv.local_space_coverage(), 6), 0.5)
check("boundaries count", len(smv.boundaries(8)), 9)
covs = [smv.range_spanned_bounds(smv.boundaries(8)[i] + 1, smv.boundaries(8)[i + 1])
        for i in range(8)]
check("shards split coverage evenly", all(abs(x - 0.0625) < 1e-6 for x in covs), True)

# 11. FBUtilities size parsing: decimal vs binary, mandatory B, case-sensitive prefixes.
print("\nsize parsing (FBUtilities parity)")
check("8GiB", parse_human_bytes("8GiB"), 8 * 1024 ** 3)
check("1GB is decimal", parse_human_bytes("1GB"), 999999999)   # Java (long) of exp(log(1000)*3)
check("1MiB", parse_human_bytes("1MiB"), 1024 ** 2)
check("binary exponent", parse_human_bytes("1*2^30B"), 1024 ** 3)
check("lowercase m is milli", parse_human_bytes("100mB"), 0)
for bad in ("512", "8Gi", "1 gib"):
    try:
        parse_human_bytes(bad)
        check("rejects %s" % bad, "accepted", "rejected")
    except ValueError:
        check("rejects %s" % bad, "rejected", "rejected")

# 12. Compaction-group isolation (CompactionStrategyManager routing).
print("\ncompaction group isolation")
grouped = group_sstables([
    SSTable("u", 0, 10, 1),
    SSTable("r", 0, 10, 1, repaired_at=99),
    SSTable("p1", 0, 10, 1, pending_repair="s1"),
    SSTable("p2", 0, 10, 1, pending_repair="s2"),
    SSTable("t1", 0, 10, 1, pending_repair="s1", transient_repair=True),
    SSTable("d1", 0, 10, 1, data_directory=1),
])
check("six distinct groups", len(grouped), 6)

# Overlapping SSTables in different groups must never compact together.
c = Controller(UCSOptions(scaling_parameters="N"))
pair_same = [SSTable("a", MIN_TOKEN, MAX_TOKEN, 1 << 30, 1.0, max_timestamp=1),
             SSTable("b", MIN_TOKEN, MAX_TOKEN, 1 << 30, 1.0, max_timestamp=2)]
res = run_to_quiescence(pair_same, c, sm)
check("same group under N compacts", res.compactions >= 1, True)

pair_split = [SSTable("a", MIN_TOKEN, MAX_TOKEN, 1 << 30, 1.0, max_timestamp=1),
              SSTable("b", MIN_TOKEN, MAX_TOKEN, 1 << 30, 1.0, max_timestamp=2,
                      repaired_at=1)]
res = run_to_quiescence(pair_split, c, sm)
check("split groups under N do not compact", res.compactions, 0)
check("split groups stay separate", res.final_count, 2)

# Compaction output inherits the group of its inputs.
both_repaired = [SSTable("a", MIN_TOKEN, MAX_TOKEN, 1 << 30, 1.0, max_timestamp=1,
                         repaired_at=5, data_directory=2),
                 SSTable("b", MIN_TOKEN, MAX_TOKEN, 1 << 30, 1.0, max_timestamp=2,
                         repaired_at=5, data_directory=2)]
res = run_to_quiescence(both_repaired, c, sm)
check("output keeps repair state", all(x.repaired_at == 5 for x in res.live), True)
check("output keeps directory", all(x.data_directory == 2 for x in res.live), True)

# 13. Generated metadata only ever contains valid Murmur3 tokens.
print("\ngenerated token validity")
gc = Controller(UCSOptions(target_sstable_size="8GiB", min_sstable_size="256MiB",
                           sstable_growth="0.3333333333333333"),
                flush_size_bytes=parse_human_bytes("512MiB"))
gen = generate(GenConfig(resident_total="2TiB", streamed_count=50,
                         streamed_size="12MiB", streamed_span="match",
                         flush_count=2, seed=5), gc, sm)
check("last tokens are valid", max(s.last for s in gen) <= MAX_TOKEN, True)
check("first tokens are valid", min(s.first for s in gen) >= MIN_TOKEN, True)
check("clamp_token(RING_END)", clamp_token(RING_END), MAX_TOKEN)

# 14. Unknown flush size uses Cassandra's 1MiB floor, not an invented default.
print("\nflush size handling")
cu = Controller(UCSOptions(scaling_parameters="T4"))
check("unknown flush is flagged", cu.flush_size_known, False)
check("unknown flush -> 1MiB floor", round(cu.get_base_sstable_size(4)),
      round((1 << 20) * (1 - 0.9 / 4)))
ck = Controller(UCSOptions(scaling_parameters="T4"), flush_size_bytes=128 << 20)
check("known flush is flagged", ck.flush_size_known, True)
check("bands scale with flush size",
      ck.get_max_level_density(0, ck.get_base_sstable_size(4))
      > cu.get_max_level_density(0, cu.get_base_sstable_size(4)) * 100, True)

# 15. Workload accounting counts ingested bytes in write amplification.
print("\nworkload accounting")
from ucs.simulate import run_workload
arrival_tables = {}


def arrivals(tick):
    if tick != 0:
        return []
    out = [SSTable("w%d" % i, MIN_TOKEN, MAX_TOKEN, 1 << 30, 1.0, max_timestamp=i)
           for i in range(4)]
    arrival_tables[tick] = out
    return out


c4 = Controller(UCSOptions(scaling_parameters="T4", target_sstable_size="1GiB"))
res = run_workload([], arrivals, ticks=5, bytes_per_tick=None,
                   controller=c4, shard_manager=sm)
check("ingested bytes counted", res.ingested_bytes, 4 << 30)
check("WA uses ingested denominator", res.write_amplification > 0, True)

# In-flight work is rate limited across ticks rather than completing instantly.
res = run_workload([], arrivals, ticks=1, bytes_per_tick=1 << 20,
                   controller=c4, shard_manager=sm, concurrent_compactors=1)
check("tick budget bounds completed work", res.compactions, 0)
check("work is in flight, not lost", res.in_flight_at_end, 1)

# 16. Option round-trip: nothing is silently dropped by persistence.
print("\noption persistence")
opts = UCSOptions(scaling_parameters="T8", overlap_inclusion_method="NONE",
                  survival_factors=(0.9,), max_sstables_to_compact=512,
                  expired_sstable_check_frequency_seconds=17)
restored = UCSOptions.from_dict(opts.as_dict())
for f in UCSOptions.TABLE_OPTIONS:
    check("round-trips %s" % f, str(getattr(restored, f)), str(getattr(opts, f)))

# 17. Cassandra option validation parity.
print("\noption validation parity")
from ucs.controller import ConfigurationError
for bad, desc in [({"flush_size_override": "0MiB"}, "explicit sub-1MiB override"),
                  ({"expired_sstable_check_frequency_seconds": "0"}, "non-positive expiry freq"),
                  ({"unsafe_aggressive_sstable_expiration": "yes"}, "non-boolean flag"),
                  ({"overlap_inclusion_method": "BOGUS"}, "unknown overlap method"),
                  ({"base_shard_count": "0"}, "zero base shard count"),
                  ({"min_sstable_size": "1GiB", "target_sstable_size": "1GiB"},
                   "min >= 70% of target")]:
    try:
        Controller(UCSOptions.from_dict(bad))
        check("rejects %s" % desc, "accepted", "rejected")
    except ConfigurationError:
        check("rejects %s" % desc, "rejected", "rejected")
# Absence of flush_size_override is still legal and means zero.
check("absent override is legal", Controller(UCSOptions()).flush_size_override, 0)

# 18. Compaction output takes the minimum repairedAt of its inputs.
print("\ncompaction output metadata")
c = Controller(UCSOptions(scaling_parameters="N", target_sstable_size="1GiB"))
mixed = [SSTable("a", MIN_TOKEN, MAX_TOKEN, 1 << 30, 1.0, max_timestamp=1, repaired_at=500),
         SSTable("b", MIN_TOKEN, MAX_TOKEN, 1 << 30, 1.0, max_timestamp=2, repaired_at=900)]
res = run_to_quiescence(mixed, c, sm)
check("min repairedAt propagates", min(x.repaired_at for x in res.live), 500)
check("all outputs carry it", all(x.repaired_at == 500 for x in res.live), True)

# 19. Repair lifecycle: pending promotes to repaired, transient is dropped.
print("\nrepair session lifecycle")
from ucs.simulate import finish_repair_sessions
pend = [SSTable("p", 0, 10, 1, pending_repair="s1"),
        SSTable("t", 0, 10, 1, pending_repair="s1", transient_repair=True),
        SSTable("u", 0, 10, 1)]
seen = {}
kept, promoted, dropped = finish_repair_sessions(pend, 0, seen, finish_after=2)
check("nothing moves before completion", (promoted, dropped, len(kept)), (0, 0, 3))
kept, promoted, dropped = finish_repair_sessions(kept, 5, seen, finish_after=2)
check("pending promoted", promoted, 1)
check("transient dropped", dropped, 1)
check("survivor count", len(kept), 2)
check("promoted joins repaired group",
      [x for x in kept if x.name == "p"][0].compaction_group()[0], "repaired")
check("unrepaired untouched",
      [x for x in kept if x.name == "u"][0].compaction_group()[0], "unrepaired")

# Promotion moves an SSTable out of reach of the group it came from.
print("\nincremental-repair isolation")
resident = SSTable("res", MIN_TOKEN, MAX_TOKEN, 32 << 30, 1.0, max_timestamp=1)
# Span chosen so the sliver's density equals the resident's, putting it in the
# same density level -- otherwise they could not overlap in the first place.
sliver_span = int((12 << 20) / float(32 << 30) * 2.0 ** 64)
sliver = SSTable("slv", 0, sliver_span, 12 << 20, max_timestamp=2, pending_repair="s1")
cN = Controller(UCSOptions(scaling_parameters="N", target_sstable_size="8GiB",
                           min_sstable_size="256MiB"),
                flush_size_bytes=parse_human_bytes("512MiB"))
res = run_to_quiescence([resident, sliver], cN, sm)
check("pending sliver cannot merge with unrepaired resident", res.compactions, 0)
sliver2 = SSTable("slv", 0, sliver_span, 12 << 20, max_timestamp=2)   # same group
res = run_to_quiescence([resident, sliver2], cN, sm)
check("same-group sliver does merge", res.compactions >= 1, True)

# 20. Pending estimates exclude inputs locked by in-flight compactions.
print("\npending excludes in-flight")
from ucs.simulate import survey
four = [SSTable("s%d" % i, MIN_TOKEN, MAX_TOKEN, 1 << 30, 1.0, max_timestamp=i)
        for i in range(4)]
c4 = Controller(UCSOptions(scaling_parameters="T4", target_sstable_size="1GiB"))
p_all, _, _ = survey(four, c4, sm)
p_locked, _, _ = survey(four, c4, sm, compacting=set(four))
check("pending counted when free", p_all >= 1, True)
check("pending zero when locked", p_locked, 0)

# 21. Port fidelity on the subtle bits of chooseCompactionPick / constructPick.
print("\nselection fidelity")
full = lambda n, sz, ts: SSTable(n, MIN_TOKEN, MAX_TOKEN, sz, 1.0, max_timestamp=ts)

# chooseCompactionPick assigns `selected = pick` whenever levelOverlap is the new
# maximum -- even when that pick is null.  A level below its own threshold with
# the highest overlap therefore suppresses compaction in every other level.
c = Controller(UCSOptions(scaling_parameters="T4, N"), flush_size_bytes=128 << 20)
u = UnifiedCompactionStrategy(c, sm)
high = [full("H%d" % i, 4 << 30, 10 + i) for i in range(2)]      # level 4, overlap 2, T=2
low = [full("L%d" % i, 100 << 20, i) for i in range(3)]          # level 0, overlap 3, T=4
pick, pending, _ = u.get_next_compaction_pick(high)
check("higher level alone yields a pick", pick is not None, True)
pick, pending, _ = u.get_next_compaction_pick(low + high)
check("sub-threshold level masks lower levels", pick, None)
check("...while pending still reports work", pending >= 1, True)

# Ties on overlap prefer the lower level (the comparison is strict >).
c2 = Controller(UCSOptions(scaling_parameters="T4"), flush_size_bytes=128 << 20)
u2 = UnifiedCompactionStrategy(c2, sm)
tie = ([full("A%d" % i, 100 << 20, i) for i in range(4)]
       + [full("B%d" % i, 1 << 30, 10 + i) for i in range(4)])
pick, _, levels = u2.get_next_compaction_pick(tie)
check("overlap tie prefers lower level", pick.level,
      min(l.index for l in levels if l.sstables))

# Level membership is `density < level.max`, strictly.
lvl0_max = u2.form_levels([full("x", 1 << 20, 1)])[0].max
at_max = full("e", int(lvl0_max), 1)
under = full("u", int(lvl0_max) - 1, 1)
check("density == max goes up a level",
      [l.index for l in u2.form_levels([at_max]) if l.sstables][0], 1)
check("density just under stays", [l.index for l in u2.form_levels([under]) if l.sstables][0], 0)

# selectPickSize -- the worked example in Bucket.constructPick's javadoc:
# "for w=2 and 55 sstables, pick a compaction of 16"; "for w=-2 and 55, pick 48".
for params, want in (("T4", 16), ("L4", 48)):
    cp = Controller(UCSOptions(scaling_parameters=params, max_sstables_to_compact=0),
                    flush_size_bytes=128 << 20)
    up = UnifiedCompactionStrategy(cp, sm)
    pick, _, _ = up.get_next_compaction_pick([full("M%d" % i, 1 << 30, i) for i in range(55)])
    check("%s with 55 overlapping picks %d" % (params, want), len(pick), want)

# 22. Overlap inclusion methods over a genuine chain A-B-C-D.
print("\noverlap inclusion methods")
U = 1 << 50


def seg(n, a, b, ts):
    first, last = a * U, b * U
    return SSTable(n, first, last, 1 << 30, (last - first + 1) / 2.0 ** 64, max_timestamp=ts)


chain = [seg("A", 0, 30, 1), seg("B", 20, 50, 2), seg("C", 40, 70, 3), seg("D", 60, 90, 4)]
expected = {"NONE": 2, "SINGLE": 3, "TRANSITIVE": 4}
for method, want in expected.items():
    cm = Controller(UCSOptions(scaling_parameters="N", overlap_inclusion_method=method),
                    flush_size_bytes=128 << 20)
    um = UnifiedCompactionStrategy(cm, sm)
    pick, _, _ = um.get_next_compaction_pick(chain)
    check("%s pulls %d of the chain" % (method, want), len(pick), want)

# 23. Insert/repair workload.
print("\ninsert and repair workload")
from ucs.workload import Workload, WorkloadConfig, bytes_in_range
from ucs.simulate import run_workload

cw = Controller(UCSOptions(scaling_parameters="T4, T4, N", target_sstable_size="8GiB",
                           min_sstable_size="256MiB", sstable_growth="0.3333333333333333"),
                flush_size_bytes=parse_human_bytes("512MiB"))
resident = generate(GenConfig(resident_total="2TiB", seed=1), cw, sm)
check("resident laid out shard-aligned", len(resident) > 1, True)

# Inserts alone must produce flushes and nothing else.
w = Workload(WorkloadConfig(write_rate="20MiB", memtable_flush_threshold="1GiB",
                            repair_mode="none"), cw, sm)
res = run_workload(list(resident), w.on_tick, 10, None, cw, sm)
check("inserts flush", w.stats["flushes"] > 0, True)
check("inserts stream nothing", w.stats["streamed_bytes"], 0)
check("insert bytes are ingested", res.ingested_bytes > 0, True)

# A repair session flushes the memtable even when it is below the threshold.
w = Workload(WorkloadConfig(write_rate="1MiB", memtable_flush_threshold="1GiB",
                            repair_mode="full", repair_every=5, repair_segments=2), cw, sm)
run_workload(list(resident), w.on_tick, 12, None, cw, sm)
check("repair forces a flush", w.stats["forced_flushes"] > 0, True)
check("full repair streams", w.stats["streamed_bytes"] > 0, True)
check("full repair anticompacts nothing", w.stats["anticompacted"], 0)

# Full repair keeps one compaction group; incremental splits into several.
w = Workload(WorkloadConfig(repair_mode="full", repair_every=2, repair_segments=4), cw, sm)
res = run_workload(list(resident), w.on_tick, 8, None, cw, sm)
check("full repair stays in one group", len(res.groups), 1)

w = Workload(WorkloadConfig(repair_mode="incremental", repair_every=2, repair_segments=4,
                            repair_duration=2), cw, sm)
res = run_workload(list(resident), w.on_tick, 8, None, cw, sm)
check("incremental anticompacts", w.stats["anticompacted"] > 0, True)
check("incremental promotes", w.stats["promoted"] > 0, True)
check("incremental splits groups", len(res.groups) > 1, True)

# Anticompaction conserves bytes: splitting an SSTable at a repair boundary
# rewrites the same data, so it must not count as newly ingested.
expected = res.initial_bytes + res.ingested_bytes
drift = abs(sum(x.on_disk_length for x in res.live) - expected)
check("bytes conserved through repair", drift <= max(1, expected // 100000), True)

# Streamed density follows the mismatch span: scattered is far less dense.
def stream_density(mismatch):
    ww = Workload(WorkloadConfig(repair_mode="full", repair_every=1, repair_segments=1,
                                 repair_segment_span="1/512", repair_out_of_sync=0.01,
                                 repair_mismatch_span=mismatch), cw, sm)
    added, _ = ww.on_tick(0, list(resident), set())
    st = [x for x in added if x.origin == "streamed"]
    return sm.density(st[0]) if st else 0


scattered, clustered = stream_density(1.0), stream_density(0.01)
check("clustered mismatches are denser", clustered > scattered * 50, True)

# bytes_in_range agrees with the whole-ring total.
check("bytes_in_range covers everything",
      round(bytes_in_range(resident, sm, MIN_TOKEN, MAX_TOKEN)),
      sum(x.on_disk_length for x in resident))

# 24. Compaction takes time in proportion to what it reads, shared across slots.
print("\ncompaction duration and concurrency")
GiB = 1 << 30
c = Controller(UCSOptions(scaling_parameters="N", target_sstable_size="1GiB",
                          min_sstable_size="0B"), flush_size_bytes=parse_human_bytes("1GiB"))


def pair(prefix, lo, hi, ts0):
    """Two fully-overlapping 2GiB SSTables over [lo, hi] -- one 4GiB compaction."""
    span = (hi - lo + 1) / 2.0 ** 64
    return [SSTable("%s%d" % (prefix, i), lo, hi, 2 * GiB, span, max_timestamp=ts0 + i)
            for i in range(2)]


def once(tables):
    def arrivals(tick, live, compacting):
        return (list(tables) if tick == 0 else [], [])
    return arrivals


# One 4GiB compaction at 1GiB/tick takes 4 ticks.
res = run_workload([], once(pair("A", MIN_TOKEN, MAX_TOKEN, 1)), 12, GiB,
                   c, sm, concurrent_compactors=1, tick_seconds=60)
check("one compaction completed", len(res.compaction_log), 1)
entry = res.compaction_log[0]
check("reads 4GiB", entry["input_bytes"], 4 * GiB)
check("4GiB at 1GiB/tick takes 4 ticks", entry["active_ticks"], 4)
check("duration in seconds follows tick_seconds", entry["seconds"], 240.0)

# The same compaction with the whole budget to itself finishes 4x faster.
res = run_workload([], once(pair("B", MIN_TOKEN, MAX_TOKEN, 1)), 12, 4 * GiB,
                   c, sm, concurrent_compactors=1, tick_seconds=60)
check("4GiB at 4GiB/tick takes 1 tick", res.compaction_log[0]["active_ticks"], 1)

# Two concurrent compactions share the global rate limiter, so each takes twice
# as long as it would alone.
half = MIN_TOKEN // 2
both = pair("C", MIN_TOKEN, half - 1, 1) + pair("D", half, MAX_TOKEN, 20)
res1 = run_workload([], once(both), 20, 4 * GiB, c, sm,
                    concurrent_compactors=1, tick_seconds=60)
res2 = run_workload([], once(both), 20, 4 * GiB, c, sm,
                    concurrent_compactors=2, tick_seconds=60)
check("both compactions run either way",
      (len(res1.compaction_log), len(res2.compaction_log)), (2, 2))
solo = max(r["active_ticks"] for r in res1.compaction_log)
shared = max(r["active_ticks"] for r in res2.compaction_log)
check("sharing the limiter doubles each duration", shared, solo * 2)
check("serial run is not faster overall",
      max(r["finished_tick"] for r in res1.compaction_log)
      >= max(r["finished_tick"] for r in res2.compaction_log) - 1, True)

# Concurrency is a hard cap, and throughput is never exceeded.
res = run_workload([], once(both), 20, GiB, c, sm,
                   concurrent_compactors=2, tick_seconds=60)
check("never exceeds the slot count", res.busy_slot_ticks <= res.slot_ticks, True)
check("never exceeds the byte budget", res.budget_used <= res.budget_bytes + 1, True)
check("utilisation is a fraction", 0.0 <= res.slot_utilisation <= 1.0, True)

# Duration scales with input size.  Measured with a single compactor, so each
# compaction has the whole rate limiter to itself and duration is exactly
# bytes / rate; with several slots the ratio is smaller, because a compaction
# speeds up when its neighbours finish (checked separately below).
small = pair("S", MIN_TOKEN, half - 1, 1)
big = [SSTable("G%d" % i, half, MAX_TOKEN, 32 * GiB,
               (MAX_TOKEN - half + 1) / 2.0 ** 64, max_timestamp=20 + i)
       for i in range(2)]
res = run_workload([], once(small + big), 400, 2 * GiB, c, sm,
                   concurrent_compactors=1, tick_seconds=60)
by_size = sorted(res.compaction_log, key=lambda r: r["input_bytes"])
check("small compaction is shorter than large",
      by_size[0]["active_ticks"] < by_size[-1]["active_ticks"], True)
check("4GiB at 2GiB/tick takes 2 ticks", by_size[0]["active_ticks"], 2)
check("64GiB at 2GiB/tick takes 32 ticks", by_size[-1]["active_ticks"], 32)
check("duration is exactly bytes / rate when alone",
      by_size[-1]["active_ticks"] / by_size[0]["active_ticks"],
      by_size[-1]["input_bytes"] / by_size[0]["input_bytes"])

# With two slots the big compaction finishes sooner than 16x the small one,
# because it gets the whole limiter once the small one is done.
res2 = run_workload([], once(small + big), 400, 2 * GiB, c, sm,
                    concurrent_compactors=2, tick_seconds=60)
shared_ratio = (max(r["active_ticks"] for r in res2.compaction_log)
                / min(r["active_ticks"] for r in res2.compaction_log))
check("sharing then inheriting the limiter beats strict proportionality",
      shared_ratio < 16, True)

# Unlimited throughput completes everything within the tick it starts.
res = run_workload([], once(both), 5, None, c, sm,
                   concurrent_compactors=2, tick_seconds=60)
check("unlimited throughput finishes in one tick",
      all(r["active_ticks"] == 1 for r in res.compaction_log), True)

# 25. CQL schema parsing.
print("\nCQL schema parsing")
from ucs.schema import (KeyspaceSchema, SchemaError, load_schema, parse_schema,
                        schema_notes, select_table, strip_comments,
                        ucs_options_from_table)

table, ks = load_schema("examples/table.cql")
check("table name", table.full_name, "demo.records_by_id")
opts, ignored = ucs_options_from_table(table)
check("scaling_parameters survives its commas", opts["scaling_parameters"], "T4, T4, N")
check("target_sstable_size", opts["target_sstable_size"], "8GiB")
check("min_sstable_size", opts["min_sstable_size"], "256MiB")
check("base_shard_count", opts["base_shard_count"], "4")
check("max_sstables_to_compact", opts["max_sstables_to_compact"], "512")
check("nothing ignored", ignored, [])
check("options build a controller",
      Controller(UCSOptions.from_dict(opts)).get_threshold(0), 4)
check("RF summed across DCs", ks.replication_factor(), 3)
check("compression is flagged",
      any("compression" in n for n in schema_notes(table, ks)), True)

# A literal statement on the command line, not a file.
literal = ("CREATE TABLE ks.t (k int PRIMARY KEY) WITH compaction = "
           "{'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T8'}")
t2, _ = load_schema(literal)
check("literal CQL parses", ucs_options_from_table(t2)[0]["scaling_parameters"], "T8")
check("short class name accepted", t2.compaction["class"], "UnifiedCompactionStrategy")

# Comments, escaped quotes and multiple statements.
messy = """
-- leading comment with a ; semicolon
/* block
   comment */
CREATE TABLE ks.a (k int PRIMARY KEY) WITH comment = 'it''s got a quote; and a semicolon'
  AND compaction = {'class': 'UnifiedCompactionStrategy'};
CREATE TABLE ks.b (k int PRIMARY KEY) WITH compaction = {'class': 'UnifiedCompactionStrategy'};
"""
tables, _ = parse_schema(messy)
check("both tables found", [t.full_name for t in tables], ["ks.a", "ks.b"])
check("escaped quote preserved", tables[0].options["comment"],
      "it's got a quote; and a semicolon")
check("comments stripped", "leading comment" in strip_comments(messy), False)

# Choosing between several tables.
try:
    select_table(tables)
    check("ambiguous schema is rejected", "accepted", "rejected")
except SchemaError:
    check("ambiguous schema is rejected", "rejected", "rejected")
check("--table selects by full name", select_table(tables, "ks.b").name, "b")
check("--table selects by bare name", select_table(tables, "a").name, "a")
try:
    select_table(tables, "nope")
    check("unknown table is rejected", "accepted", "rejected")
except SchemaError:
    check("unknown table is rejected", "rejected", "rejected")

# Strategies the simulator does not implement must fail loudly.
for cls in ("SizeTieredCompactionStrategy", "LeveledCompactionStrategy",
            "TimeWindowCompactionStrategy"):
    t3, _ = load_schema("CREATE TABLE k.t (k int PRIMARY KEY) WITH compaction = "
                        "{'class': '%s'}" % cls)
    try:
        ucs_options_from_table(t3)
        check("rejects %s" % cls, "accepted", "rejected")
    except SchemaError:
        check("rejects %s" % cls, "rejected", "rejected")

# SimpleStrategy replication factor.
_t, ks2 = load_schema(
    "CREATE KEYSPACE k WITH replication = {'class': 'SimpleStrategy', "
    "'replication_factor': '2'}; "
    "CREATE TABLE k.t (k int PRIMARY KEY) WITH compaction = "
    "{'class': 'UnifiedCompactionStrategy'};")
check("SimpleStrategy RF", ks2.replication_factor(), 2)

# TTL and multi-DC notes.
t4, ks4 = load_schema(
    "CREATE KEYSPACE k WITH replication = {'class': 'NetworkTopologyStrategy', "
    "'dc1': '3', 'dc2': '2'}; "
    "CREATE TABLE k.t (k int PRIMARY KEY) WITH default_time_to_live = 86400 "
    "AND compaction = {'class': 'UnifiedCompactionStrategy'};")
check("multi-DC RF summed", ks4.replication_factor(), 5)
check("TTL is flagged", any("time_to_live" in n for n in schema_notes(t4, ks4)), True)

# 26. The CLI honours schema options, and --set still wins.
print("\nschema on the command line")
import subprocess
HERE = os.path.dirname(os.path.abspath(__file__))


def run_cli(*argv):
    return subprocess.run([sys.executable, os.path.join(HERE, "ucs_sim.py")] + list(argv),
                          capture_output=True, text=True, cwd=HERE)


state = os.path.join(HERE, "scenarios", "_test_schema.json")
r = run_cli("gen", "--schema", "examples/table.cql", "--flush-size", "512MiB",
            "-o", state, "--resident-total", "100GiB", "--seed", "1")
check("gen from schema succeeds", r.returncode, 0)
r = run_cli("analyze", "--schema", "examples/table.cql", "--flush-size", "512MiB", state)
check("analyze from schema succeeds", r.returncode, 0)
check("schema options are used", "scaling_parameters: T4, T4, N" in r.stdout, True)
check("table name is shown", "demo.records_by_id" in r.stdout, True)
r = run_cli("analyze", "--schema", "examples/table.cql", "--set",
            "scaling_parameters=T8", "--flush-size", "512MiB", state)
check("--set overrides the schema", "scaling_parameters: T8" in r.stdout, True)
r = run_cli("analyze", "--schema",
            "CREATE TABLE k.t (k int PRIMARY KEY) WITH compaction = "
            "{'class': 'SizeTieredCompactionStrategy'}", state)
check("non-UCS schema exits non-zero", r.returncode != 0, True)
check("non-UCS schema explains why",
      "only implements UnifiedCompactionStrategy" in (r.stderr + r.stdout), True)
if os.path.exists(state):
    os.remove(state)

# 27. Recordings for the viewer.
print("\nrecordings")
from ucs.record import record_drain, record_snapshot, record_workload
from ucs.server import materialise

rc = Controller(UCSOptions(scaling_parameters="T4, T4, N", target_sstable_size="1GiB",
                           min_sstable_size="100MiB", base_shard_count=4,
                           sstable_growth="0.3333333333333333", max_sstables_to_compact=512),
                flush_size_bytes=parse_human_bytes("128MiB"))
tables = generate(GenConfig(resident_total="64GiB", streamed_count=20,
                            streamed_size="6MiB", streamed_span="match",
                            streamed_size_jitter=0.5, seed=11), rc, sm)

snap = record_snapshot(tables, rc, sm, "snap")
check("snapshot has one frame", len(snap["frames"]), 1)
check("every sstable is registered", len(snap["sst"]), len(tables))
check("frame 0 adds the whole starting set", len(snap["frames"][0]["add"]), len(tables))
check("live count matches", snap["frames"][0]["stat"]["live"], len(tables))
check("bands are present", len(snap["meta"]["bands"]) > 0, True)
check("every band's grid is included",
      all(str(b["sc"]) in snap["meta"]["grids"] for b in snap["meta"]["bands"]), True)
check("geometry is normalised into 0..1",
      all(0 <= v["x0"] <= 1 and 0 <= v["x1"] <= 1 for v in snap["sst"].values()), True)
check("options round-trip into the recording",
      snap["meta"]["options"]["scaling_parameters"], "T4, T4, N")

# A masked snapshot must say so; an unmasked one must offer a pick.
masked = record_snapshot(
    generate(GenConfig(resident_total="64GiB", streamed_count=20, streamed_size="6MiB",
                       streamed_span="match", streamed_size_jitter=0.5,
                       flush_count=3, flush_size="128MiB", seed=11), rc, sm),
    rc, sm, "masked")
check("masking is recorded", bool(masked["frames"][0].get("mask")), True)
check("masked frame offers no pick", masked["frames"][0].get("pick"), None)
check("unmasked frame offers a pick", bool(snap["frames"][0].get("pick")), True)

drain = record_drain(tables, rc, sm, "drain")
check("drain records a frame per compaction", len(drain["frames"]) > 1, True)
check("drain reduces the live count",
      drain["frames"][-1]["stat"]["live"] < drain["frames"][0]["stat"]["live"], True)
check("drain reaches quiescence", drain["frames"][-1]["stat"]["pending"], 0)
comps = [c for f in drain["frames"] for c in f.get("comp", [])]
check("compactions are recorded", len(comps) > 0, True)
check("compaction inputs resolve to sstables",
      all(str(i) in drain["sst"] for c in comps for i in c["in"]), True)
check("compaction outputs resolve to sstables",
      all(str(i) in drain["sst"] for c in comps for i in c["out"]), True)
check("compactions have at least two inputs",
      all(len(c["in"]) >= 2 for c in comps), True)

# Replaying the log must reproduce the recorded live count at every frame.
ok = True
for f in drain["frames"]:
    liveids, _g = materialise(drain, f["t"])
    if len(liveids) != f["stat"]["live"]:
        ok = False
        break
check("replay matches the recorded live count at every frame", ok, True)

# A workload recording: one frame per tick, with repair moving files between groups.
wl = Workload(WorkloadConfig(write_rate="8MiB", memtable_flush_threshold="256MiB",
                             repair_mode="incremental", repair_every=3,
                             repair_segments=4, repair_segment_span="1/64",
                             repair_out_of_sync=0.05, repair_duration=2), rc, sm)
run = record_workload(generate(GenConfig(resident_total="64GiB", seed=11), rc, sm),
                      wl, 12, None, rc, sm, title="wl", tick_seconds=60)
check("one frame per tick", len(run["frames"]), 12)
check("workload stats travel with it", run["meta"]["workload"]["sessions"] > 0, True)
check("result summary travels with it", "write_amplification" in run["meta"]["result"], True)
check("incremental repair splits into groups", len(run["meta"]["groups"]) > 1, True)
check("group changes are recorded as moves",
      any(f.get("mv") for f in run["frames"]), True)
# Every SSTable must carry the group it was born into, not just the ones that
# later move: without it the viewer files them all under group 0.
check("every sstable records its initial group",
      all("g" in v for v in run["sst"].values()), True)
check("initial groups span more than one group",
      len({v["g"] for v in run["sst"].values()}) > 1, True)
check("initial groups are valid indices",
      all(0 <= v["g"] < len(run["meta"]["groups"]) for v in run["sst"].values()), True)
# Files created inside a pending-repair session must not read as unrepaired.
pending_groups = {i for i, g in enumerate(run["meta"]["groups"]) if g.startswith("pending")}
check("files are born into pending-repair groups",
      any(v["g"] in pending_groups for v in run["sst"].values()), True)
ok = all(len(materialise(run, f["t"])[0]) == f["stat"]["live"] for f in run["frames"])
check("workload replay matches live counts", ok, True)

# 28. The HTTP endpoints.
print("\nviewer server")
import threading
import urllib.request
import urllib.error
from http.server import ThreadingHTTPServer
from ucs.server import Handler

handler = type("T", (Handler,), {"doc": drain, "quiet": True})
srv = ThreadingHTTPServer(("127.0.0.1", 0), handler)
port = srv.server_address[1]
th = threading.Thread(target=srv.serve_forever, daemon=True)
th.start()
base = "http://127.0.0.1:%d" % port


def fetch(path):
    with urllib.request.urlopen(base + path, timeout=10) as r:
        return r.status, r.headers.get("Content-Type", ""), r.read()


try:
    st, ct, body = fetch("/")
    check("GET / serves the viewer", st, 200)
    check("viewer is HTML", "text/html" in ct, True)
    check("viewer carries the canvas", b'id="map"' in body, True)
    st, ct, body = fetch("/api/run")
    doc = json.loads(body)
    check("GET /api/run returns the recording", len(doc["frames"]), len(drain["frames"]))
    st, ct, body = fetch("/api/meta")
    check("GET /api/meta returns metadata", json.loads(body)["kind"], "drain")
    st, ct, body = fetch("/api/frame/0")
    check("GET /api/frame/0 materialises",
          len(json.loads(body)["live"]), drain["frames"][0]["stat"]["live"])
    st, ct, body = fetch("/favicon.ico")
    check("favicon is served, not 404", st, 200)
    try:
        fetch("/nope")
        check("unknown paths 404", "served", "404")
    except urllib.error.HTTPError as e:
        check("unknown paths 404", e.code, 404)
    try:
        fetch("/api/frame/abc")
        check("bad tick is rejected", "accepted", "400")
    except urllib.error.HTTPError as e:
        check("bad tick is rejected", e.code, 400)
    # gzip on demand
    req = urllib.request.Request(base + "/api/run")
    req.add_header("Accept-Encoding", "gzip")
    with urllib.request.urlopen(req, timeout=10) as r:
        check("large responses are gzipped", r.headers.get("Content-Encoding"), "gzip")
finally:
    srv.shutdown()
    srv.server_close()

print()
if FAILURES:
    print("%d FAILURE(S)" % len(FAILURES))
    sys.exit(1)
print("all checks passed")
