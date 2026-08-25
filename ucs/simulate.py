"""Executing the picks UCS makes, with Cassandra's compaction-group isolation.

Two things this module gets right that a naive UCS simulation does not:

* **Group isolation.** CompactionStrategyManager routes SSTables to separate
  strategy instances by repair status and data directory (and pending-repair
  SSTables by session).  A pick can only ever draw from one group, so two
  overlapping SSTables in different groups never compact together regardless of
  the scaling parameters.  Every entry point here groups first, then runs UCS
  per group.
* **In-flight work.** Compaction is rate limited while it runs, so a large
  operation spans several ticks and its inputs stay locked meanwhile.

Compaction output follows ShardedCompactionWriter/ShardedMultiWriter: the shard
count comes from Controller.getNumShards(combinedDensity * shardSetCoverage)
and the result is split at every shard boundary the input span crosses.

Data is assumed uniformly distributed across each input's token span, and rows
are assumed not to overlap between inputs, so output bytes = input bytes (scale
with `merge_yield` to model overwrites/tombstone purging).  Expiration is not
modelled.
"""

from dataclasses import dataclass, field

from .controller import Controller
from .model import SSTable, describe_group, group_sstables
from .shards import ShardManager
from .strategy import UnifiedCompactionStrategy


class NameGen:
    def __init__(self, prefix="c", start=0):
        self.prefix = prefix
        self.n = start

    def __call__(self):
        self.n += 1
        return "%s-%d" % (self.prefix, self.n)


def compact(pick, shard_manager, controller, name_gen, merge_yield=1.0):
    """Produce the output SSTables of compacting `pick`.

    Mirrors UnifiedCompactionTask.getCompactionWriter + ShardedMultiWriter.
    Repair state and directory are inherited from the inputs, which all share a
    compaction group by construction.
    """
    sm = shard_manager
    density = sm.calculate_combined_density(pick)
    num_shards = controller.get_num_shards(density * sm.shard_set_coverage())
    edges = sm.boundaries(num_shards)

    lo = min(s.first for s in pick)
    hi = max(s.last for s in pick)
    max_ts = max(s.max_timestamp for s in pick)
    min_ts = min(s.min_timestamp for s in pick)
    generation = max(s.generation for s in pick) + 1
    proto = pick[0]
    # CompactionAwareWriter: minRepairedAt = CompactionTask.getMinRepairedAt(inputs).
    # pendingRepair/isTransient are uniform across a group by construction.
    min_repaired_at = min(s.repaired_at for s in pick)

    input_cov = []
    for s in pick:
        cov = sm.range_spanned_bounds(s.first, s.last)
        input_cov.append(cov if cov > 0 else None)

    outputs = []
    for i in range(len(edges) - 1):
        shard_lo, shard_hi = sm.shard_bounds(edges, i)
        first = max(shard_lo, lo)
        last = min(shard_hi, hi)
        if last < first:
            continue

        size = 0.0
        for s, cov in zip(pick, input_cov):
            if s.last < first or s.first > last:
                continue
            if cov is None:
                overlap_tokens = min(s.last, last) - max(s.first, first) + 1
                size += s.on_disk_length * overlap_tokens / max(1, s.span_tokens)
            else:
                part = sm.range_spanned_bounds(max(s.first, first), min(s.last, last))
                size += s.on_disk_length * (part / cov)
        size = int(round(size * merge_yield))
        if size <= 0:
            continue

        outputs.append(SSTable(
            name=name_gen(), first=first, last=last, on_disk_length=size,
            token_space_coverage=sm.range_spanned_bounds(first, last),
            max_timestamp=max_ts, min_timestamp=min_ts,
            origin="compacted", generation=generation,
            repaired_at=min_repaired_at,
            pending_repair=proto.pending_repair,
            transient_repair=proto.transient_repair,
            data_directory=proto.data_directory,
        ))
    return outputs


@dataclass
class SimResult:
    initial_count: int = 0
    final_count: int = 0
    initial_bytes: int = 0
    final_bytes: int = 0
    ingested_bytes: int = 0
    ingested_count: int = 0
    compactions: int = 0
    sstables_read: int = 0
    bytes_read: int = 0
    bytes_written: int = 0
    initial_pending: int = 0
    final_pending: int = 0
    initial_max_overlap: int = 0
    final_max_overlap: int = 0
    final_by_origin: dict = field(default_factory=dict)
    original_survivors: dict = field(default_factory=dict)
    stopped_reason: str = "quiescent"
    live: list = field(default_factory=list)
    groups: dict = field(default_factory=dict)   # group key -> levels
    series: list = field(default_factory=list)
    in_flight_at_end: int = 0
    repair_promoted: int = 0
    repair_dropped: int = 0
    removed_count: int = 0
    workload_stats: dict = field(default_factory=dict)
    compaction_log: list = field(default_factory=list)
    tick_seconds: float = 0.0
    busy_slot_ticks: int = 0
    slot_ticks: int = 0
    budget_bytes: float = 0.0
    budget_used: float = 0.0

    @property
    def slot_utilisation(self):
        return self.busy_slot_ticks / self.slot_ticks if self.slot_ticks else 0.0

    @property
    def throughput_utilisation(self):
        return self.budget_used / self.budget_bytes if self.budget_bytes else 0.0

    @property
    def write_amplification(self):
        """Bytes rewritten per byte that entered the system (initial + net ingested)."""
        denom = self.initial_bytes + self.ingested_bytes
        return self.bytes_written / denom if denom else 0.0

    @property
    def levels(self):
        """Levels of the largest group, for single-group reports."""
        if not self.groups:
            return []
        return max(self.groups.values(), key=lambda ls: sum(len(l.sstables) for l in ls))


def _origin_counts(sstables):
    counts = {}
    for s in sstables:
        counts[s.origin] = counts.get(s.origin, 0) + 1
    return counts


def _survivor_counts(live, original_names):
    counts = {}
    for s in live:
        if s.name in original_names:
            counts[s.origin] = counts.get(s.origin, 0) + 1
    return counts


def survey(sstables, controller, shard_manager, seed=0, compacting=()):
    """Per-group pending-task estimate, max overlap and levels, without compacting.

    `compacting` is excluded exactly as a fresh Cassandra selection excludes
    getCompacting(); counting locked inputs as pending would double-count work
    that is already running.
    """
    pending = 0
    max_overlap = 0
    groups = {}
    for key, members in group_sstables(sstables).items():
        strategy = UnifiedCompactionStrategy(controller, shard_manager, seed=seed)
        _pick, p, levels = strategy.get_next_compaction_pick(members, compacting)
        pending += p
        max_overlap = max([max_overlap] + [l.max_overlap for l in levels])
        groups[key] = levels
    return pending, max_overlap, groups


def run_to_quiescence(sstables, controller=None, shard_manager=None, seed=0,
                      max_compactions=100000, merge_yield=1.0, trace=None,
                      detect_oscillation=True):
    """Run compactions until UCS has nothing left to do in any group.

    This is the direct test of whether a set of SSTables is *stranded* (UCS
    declines to compact it) or merely *backlogged* (UCS will get to it).
    """
    controller = controller or Controller()
    sm = shard_manager or ShardManager()
    name_gen = NameGen()

    live = list(sstables)
    original_names = {s.name for s in live}
    res = SimResult()
    res.initial_count = len(live)
    res.initial_bytes = sum(s.on_disk_length for s in live)
    res.initial_pending, res.initial_max_overlap, _ = survey(live, controller, sm, seed)

    reasons = []
    final_live = []
    for key, members in group_sstables(live).items():
        strategy = UnifiedCompactionStrategy(controller, sm, seed=seed)
        group_live = list(members)
        seen = set()
        while True:
            pick, pending, _levels = strategy.get_next_compaction_pick(group_live)
            res.series.append((res.compactions, len(group_live), pending))
            if pick is None:
                break
            if res.compactions >= max_compactions:
                reasons.append("max_compactions reached (%d)" % max_compactions)
                break

            outputs = compact(pick, sm, controller, name_gen, merge_yield)
            if trace:
                trace(res.compactions, pick, outputs, pending, key)

            picked = set(pick)
            group_live = [s for s in group_live if s not in picked] + outputs
            res.compactions += 1
            res.sstables_read += len(pick)
            res.bytes_read += sum(s.on_disk_length for s in pick)
            res.bytes_written += sum(s.on_disk_length for s in outputs)

            if detect_oscillation:
                sig = tuple(sorted((s.first, s.last, s.on_disk_length) for s in group_live))
                if sig in seen:
                    reasons.append("oscillation in group %s" % describe_group(key))
                    break
                seen.add(sig)
        final_live.extend(group_live)

    res.stopped_reason = "; ".join(reasons) if reasons else "quiescent"
    res.final_pending, res.final_max_overlap, res.groups = survey(
        final_live, controller, sm, seed)
    res.final_count = len(final_live)
    res.final_bytes = sum(s.on_disk_length for s in final_live)
    res.final_by_origin = _origin_counts(final_live)
    res.original_survivors = _survivor_counts(final_live, original_names)
    res.live = final_live
    return res


def finish_repair_sessions(live, tick, first_seen, finish_after):
    """Promote pending-repair SSTables whose session has completed.

    CompactionStrategyManager runs repair-finished work before any normal
    compaction: successful pending SSTables become repaired, and successful
    transient-repair SSTables are dropped.  Modelled here as an instantaneous
    metadata change at the tick the session completes, which is where it
    matters -- promotion moves an SSTable into a different compaction group.
    Returns (still_live, promoted, dropped).
    """
    if not finish_after:
        return live, 0, 0
    promoted = dropped = 0
    out = []
    for s in live:
        if s.pending_repair is None:
            out.append(s)
            continue
        started = first_seen.setdefault(s.pending_repair, tick)
        if tick - started < finish_after:
            out.append(s)
            continue
        if s.transient_repair:
            dropped += 1          # transient data is discarded on success
            continue
        s.repaired_at = s.max_timestamp or (tick + 1)
        s.pending_repair = None
        s.transient_repair = False
        promoted += 1
        out.append(s)
    return out, promoted, dropped


def run_workload(initial, events, ticks, bytes_per_tick, controller=None,
                 shard_manager=None, seed=0, merge_yield=1.0,
                 concurrent_compactors=2, repair_finish_after=0, tick_seconds=0.0,
                 recorder=None):
    """Steady-state loop with rate-limited, multi-tick compactions.

    `events` is either a plain `arrivals(tick)` returning new SSTables, or a
    richer `events(tick, live, compacting) -> (added, removed)` -- the form
    `ucs.workload.Workload` implements, which also anticompacts and moves
    SSTables between repair groups.

    `bytes_per_tick` is the shared throughput budget
    (compaction_throughput_MiB_s * tick_seconds * 2**20); None for unlimited.

    A started compaction holds its inputs (they are excluded from selection,
    as Cassandra excludes `getCompacting()`) and consumes budget across as many
    ticks as its input size requires; SSTables it holds are never removed or
    re-grouped underneath it.
    """
    import inspect
    try:
        arity = len(inspect.signature(events).parameters)
    except (TypeError, ValueError):
        arity = 1
    controller = controller or Controller()
    sm = shard_manager or ShardManager()
    name_gen = NameGen()

    live = list(initial)
    original_names = {s.name for s in live}
    res = SimResult()
    res.initial_count = len(live)
    res.initial_bytes = sum(s.on_disk_length for s in live)
    res.initial_pending, res.initial_max_overlap, _ = survey(live, controller, sm, seed)

    strategies = {}
    current_tick = [0]
    res.tick_seconds = tick_seconds
    in_flight = []          # dicts: pick, outputs, remaining, group
    compacting = set()
    session_first_seen = {}
    res.repair_promoted = 0
    res.repair_dropped = 0

    def strategy_for(key):
        st = strategies.get(key)
        if st is None:
            st = strategies[key] = UnifiedCompactionStrategy(controller, sm, seed=seed)
        return st

    def start_ops():
        """Fill idle compactor slots, busiest group first.

        CompactionStrategyManager sorts its task suppliers by estimated
        remaining tasks descending and takes the first that yields a task;
        filling every slot from whichever group sorts first alphabetically
        would change batching and write amplification.
        """
        started = 0
        groups = group_sstables(live)
        ranked = []
        for key, members in groups.items():
            _pick, pending, _levels = strategy_for(key).get_next_compaction_pick(
                members, compacting)
            ranked.append((pending, key, members))
        ranked.sort(key=lambda r: (-r[0], str(r[1])))

        for _pending, key, members in ranked:
            while len(in_flight) < concurrent_compactors:
                pick, _p, _levels = strategy_for(key).get_next_compaction_pick(
                    members, compacting)
                if pick is None:
                    break
                outputs = compact(pick, sm, controller, name_gen, merge_yield)
                input_bytes = float(sum(s.on_disk_length for s in pick))
                in_flight.append({"pick": list(pick), "outputs": outputs,
                                  "remaining": input_bytes,
                                  "input_bytes": input_bytes,
                                  "inputs": len(pick),
                                  "level": pick.level,
                                  "overlap": pick.overlap,
                                  "started": current_tick[0],
                                  "active_ticks": 0,
                                  "group": key})
                compacting.update(pick)
                started += 1
            if len(in_flight) >= concurrent_compactors:
                break
        return started

    def complete(op):
        picked = set(op["pick"])
        live[:] = [s for s in live if s not in picked] + op["outputs"]
        compacting.difference_update(picked)
        tick_added.extend(op["outputs"])
        tick_removed.extend(op["pick"])
        res.compactions += 1
        res.sstables_read += len(op["pick"])
        res.bytes_read += sum(s.on_disk_length for s in op["pick"])
        res.bytes_written += sum(s.on_disk_length for s in op["outputs"])
        res.compaction_log.append({
            "in_names": [x.name for x in op["pick"]],
            "out_names": [x.name for x in op["outputs"]],
            "started_tick": op["started"],
            "finished_tick": current_tick[0],
            "active_ticks": max(1, op["active_ticks"]),
            "seconds": max(1, op["active_ticks"]) * tick_seconds,
            "input_bytes": int(op["input_bytes"]),
            "inputs": op["inputs"],
            "outputs": len(op["outputs"]),
            "level": op["level"],
            "overlap": op["overlap"],
            "group": describe_group(op["group"]),
        })

    tick_added, tick_removed = [], []
    for tick in range(ticks):
        current_tick[0] = tick
        log_mark = len(res.compaction_log)
        tick_added.clear()
        tick_removed.clear()
        if arity >= 3:
            new, gone = events(tick, live, compacting)
            new, gone = list(new or ()), list(gone or ())
        else:
            new, gone = list(events(tick) or ()), []
        if gone:
            doomed = set(gone)
            live[:] = [s for s in live if s not in doomed]
            res.removed_count += len(doomed)
        live.extend(new)
        res.ingested_count += len(new)
        # Net bytes: a workload event that rewrites existing data (anticompaction
        # splitting an SSTable at a repair boundary) adds and removes the same
        # bytes, so it must not inflate the write-amplification denominator.
        res.ingested_bytes += (sum(s.on_disk_length for s in new)
                               - sum(s.on_disk_length for s in gone))

        # Repair-finished work runs before normal compaction.  Only SSTables
        # that are not locked by an in-flight compaction can change group.
        if repair_finish_after:
            movable = [s for s in live if s not in compacting]
            locked = [s for s in live if s in compacting]
            movable, promoted, dropped = finish_repair_sessions(
                movable, tick, session_first_seen, repair_finish_after)
            live[:] = movable + locked
            res.repair_promoted += promoted
            res.repair_dropped += dropped

        budget = float("inf") if bytes_per_tick is None else float(bytes_per_tick)
        if bytes_per_tick is not None:
            res.budget_bytes += float(bytes_per_tick)
        spent_this_tick = 0.0
        progressed = set()
        guard = 0
        while guard < 10000:
            guard += 1
            started = start_ops()
            if not in_flight or budget <= 0:
                break
            # The rate limiter is global, so concurrent compactions share it.
            # A compaction therefore takes longer the more inputs it has *and*
            # the more of them are running alongside it.
            share = budget / len(in_flight)
            finished = []
            for op in in_flight:
                take = min(op["remaining"], share)
                if take > 0:
                    op["remaining"] -= take
                    budget -= take
                    spent_this_tick += take
                    progressed.add(id(op))
                if op["remaining"] <= 1e-6:
                    finished.append(op)
            for op in finished:
                if id(op) in progressed or op["active_ticks"] == 0:
                    op["active_ticks"] += 1
                in_flight.remove(op)
                complete(op)
            if not finished and not started:
                break
        # Anything still running spent this whole tick on it.
        for op in in_flight:
            if id(op) in progressed:
                op["active_ticks"] += 1
        res.budget_used += spent_this_tick
        res.busy_slot_ticks += len(in_flight)
        res.slot_ticks += concurrent_compactors

        pending, _mo, _g = survey(live, controller, sm, seed, compacting)
        res.series.append((tick, len(live), pending))
        if recorder is not None:
            # An SSTable created and then consumed within the same tick was
            # never visible to a client, so it belongs in neither list.
            created = set(map(id, new)) | set(map(id, tick_added))
            dropped = set(map(id, gone)) | set(map(id, tick_removed))
            both = created & dropped
            add = [s for s in (new + tick_added) if id(s) not in both]
            rem = [s for s in (gone + tick_removed) if id(s) not in both]
            recorder.frame(tick, live, add, rem,
                           res.compaction_log[log_mark:], pending, len(in_flight))

    res.final_pending, res.final_max_overlap, res.groups = survey(
        live, controller, sm, seed, compacting)
    res.final_count = len(live)
    res.final_bytes = sum(s.on_disk_length for s in live)
    res.final_by_origin = _origin_counts(live)
    res.original_survivors = _survivor_counts(live, original_names)
    res.in_flight_at_end = len(in_flight)
    res.stopped_reason = "workload complete"
    res.live = live
    return res
