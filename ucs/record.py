"""Build recordings for the viewer.

A recording is an event log, not a stack of snapshots: materialising every tick
of a four-thousand-file run would be tens of megabytes of near-identical JSON.
Each frame carries what changed -- SSTables added, removed, moved between
compaction groups -- plus the compactions that completed.  The client replays
forward from a keyframe.

Geometry is normalised here rather than in the browser: token positions become
0..1 across the node's local ranges, and each SSTable carries the shard count
its own density implies, so the viewer never has to reimplement getNumShards.
"""

from .model import MIN_TOKEN, RING_SIZE, describe_group, group_sstables
from .simulate import compact, run_to_quiescence, run_workload, survey
from .strategy import UnifiedCompactionStrategy

KEYFRAME_EVERY = 25


class Recorder:
    """Accumulates frames and emits the recording document."""

    def __init__(self, controller, shard_manager, title=None, tick_seconds=0.0,
                 kind="snapshot"):
        self.c = controller
        self.sm = shard_manager
        self.title = title
        self.kind = kind
        self.tick_seconds = tick_seconds
        self.sst = {}            # id -> static geometry
        self.ids = {}            # sstable name -> id
        self.groups = []         # group label -> index
        self.group_of = {}       # id -> group index
        self.frames = []
        self.grids = {}
        self._next = 1
        self._seed = None

    # -- identity ----------------------------------------------------------
    def _group_index(self, sstable):
        label = describe_group(sstable.compaction_group())
        if label not in self.groups:
            self.groups.append(label)
        return self.groups.index(label)

    def _grid(self, shard_count):
        key = str(int(shard_count))
        if key not in self.grids:
            edges = self.sm.boundaries(int(shard_count))
            self.grids[key] = [round(self._x(e), 7) for e in edges]
        return key

    def _x(self, token):
        return (token - MIN_TOKEN) / RING_SIZE

    def _level_of(self, density, bands):
        for b in bands:
            if density < b["max"]:
                return b["level"]
        return bands[-1]["level"] if bands else 0

    def register(self, sstable, bands):
        """Record an SSTable's static geometry; returns its id."""
        existing = self.ids.get(sstable.name)
        if existing is not None:
            return existing
        i = self._next
        self._next += 1
        self.ids[sstable.name] = i
        density = self.sm.density(sstable)
        shards = self.c.get_num_shards(density * self.sm.shard_set_coverage())
        self._grid(shards)
        group = self._group_index(sstable)
        self.sst[str(i)] = {
            "n": sstable.name,
            "g": group,
            "x0": round(self._x(sstable.first), 7),
            "x1": round(self._x(sstable.last + 1), 7),
            "sz": int(sstable.on_disk_length),
            "d": density,
            "o": sstable.origin,
            "lvl": self._level_of(density, bands),
            "sc": int(shards),
            "ts": int(sstable.max_timestamp),
            "gen": int(sstable.generation),
        }
        self.group_of[i] = group
        return i

    # -- bands -------------------------------------------------------------
    def bands(self, sstables):
        """The density ladder, as UCS lays it out for this controller."""
        strategy = UnifiedCompactionStrategy(self.c, self.sm)
        levels = strategy.form_levels(list(sstables))
        out = []
        for l in levels:
            shards = self.c.get_num_shards(max(l.min, 1.0) * self.sm.shard_set_coverage())
            self._grid(shards)
            out.append({"level": l.index, "T": l.threshold, "F": l.fanout,
                        "min": l.min, "max": l.max, "sc": int(shards)})
        return out

    # -- frames ------------------------------------------------------------
    def seed(self, sstables):
        """Register the starting set; it appears as additions in the first frame,
        so a client can replay from nothing."""
        self._bands_cache = self.bands(sstables)
        self._seed = [self.register(s, self._bands_cache) for s in sstables]

    def frame(self, tick, live, added, removed, completed, pending, inflight):
        bands = self._bands_cache
        add_ids, mv = [], []
        if self._seed:
            add_ids.extend(self._seed)
            self._seed = None
        for s in added:
            add_ids.append(self.register(s, bands))
        del_ids = [self.ids[s.name] for s in removed if s.name in self.ids]
        # An id in both lists was created (or seeded) and destroyed within the
        # same frame, so it was never observable: drop it from both, or a
        # client replaying del-then-add would resurrect it.
        both = set(add_ids) & set(del_ids)
        if both:
            add_ids = [i for i in add_ids if i not in both]
            del_ids = [i for i in del_ids if i not in both]

        # Repair promotion mutates an SSTable's group in place, so diff it.
        for s in live:
            i = self.ids.get(s.name)
            if i is None:
                continue
            g = self._group_index(s)
            if self.group_of.get(i) != g:
                self.group_of[i] = g
                mv.append([i, g])

        comps = []
        for r in completed:
            comps.append({
                "in": [self.ids[n] for n in r["in_names"] if n in self.ids],
                "out": [self.ids[n] for n in r["out_names"] if n in self.ids],
                "lvl": r["level"], "ovl": r["overlap"],
                "t0": r["started_tick"], "t1": r["finished_tick"],
                "secs": r["seconds"], "bytes": r["input_bytes"],
                "grp": self.groups.index(r["group"]) if r["group"] in self.groups else 0,
            })

        f = {"t": tick, "add": add_ids, "del": del_ids,
             "stat": {"live": len(live), "pending": pending, "inflight": inflight,
                      "bytes": sum(s.on_disk_length for s in live)}}
        if mv:
            f["mv"] = mv
        if comps:
            f["comp"] = comps
        f.update(self._diagnose(live))
        self.frames.append(f)

    def _diagnose(self, live):
        """Per-group next pick, and the band masking it when there is one.

        A band below its own threshold still claims the highest overlap and
        suppresses every other band's pick; the viewer needs to name it.
        """
        picks, masks = [], []
        for key, members in group_sstables(live).items():
            gi = self.groups.index(describe_group(key)) if describe_group(key) in self.groups else 0
            strategy = UnifiedCompactionStrategy(self.c, self.sm, seed=0)
            pick, pending, levels = strategy.get_next_compaction_pick(members)
            if pick is not None:
                picks.append({"grp": gi, "lvl": pick.level, "ovl": pick.overlap,
                              "in": [self.ids[s.name] for s in pick if s.name in self.ids]})
            elif pending > 0:
                blocking = max((l for l in levels if l.sstables), key=lambda l: l.max_overlap,
                               default=None)
                if blocking is not None:
                    masks.append({"grp": gi, "lvl": blocking.index,
                                  "ovl": blocking.max_overlap, "T": blocking.threshold,
                                  "pending": pending})
        out = {}
        if picks:
            out["pick"] = picks
        if masks:
            out["mask"] = masks
        return out

    # -- documents ---------------------------------------------------------
    def _meta(self, ticks):
        return {
            "title": self.title or "UCS run",
            "kind": self.kind,
            "ticks": ticks,
            "tick_seconds": self.tick_seconds,
            "options": self.c.options.as_dict(),
            "flush_size": self.c.get_flush_size_bytes(),
            "flush_known": self.c.flush_size_known,
            "coverage": self.sm.local_space_coverage(),
            "ranges": len(self.sm.local_ranges),
            "bands": self._bands_cache,
            "grids": self.grids,
            "groups": self.groups,
        }

    def document(self, ticks):
        keys = [f["t"] for i, f in enumerate(self.frames) if i % KEYFRAME_EVERY == 0]
        return {"meta": self._meta(ticks), "sst": self.sst,
                "frames": self.frames, "keys": keys}


# ------------------------------------------------------------- builders ----

def record_snapshot(sstables, controller, shard_manager, title=None):
    """One frame: the state as it stands, with the pick UCS would make next."""
    rec = Recorder(controller, shard_manager, title, kind="snapshot")
    rec.seed(sstables)
    pending, _mo, _g = survey(sstables, controller, shard_manager)
    rec.frame(0, list(sstables), [], [], [], pending, 0)
    return rec.document(1)


def record_drain(sstables, controller, shard_manager, title=None, max_compactions=100000,
                 merge_yield=1.0):
    """One frame per compaction, draining a snapshot with no new arrivals.

    This is the view for "what would the ALTER actually do to this backlog".
    """
    rec = Recorder(controller, shard_manager, title, kind="drain")
    rec.seed(sstables)
    live = list(sstables)
    pending, _mo, _g = survey(live, controller, shard_manager)
    rec.frame(0, live, [], [], [], pending, 0)

    state = {"live": live, "n": 0}

    def trace(i, pick, outputs, pending_now, key):
        picked = set(pick)
        state["live"] = [s for s in state["live"] if s not in picked] + list(outputs)
        state["n"] += 1
        entry = {"in_names": [s.name for s in pick],
                 "out_names": [s.name for s in outputs],
                 "level": pick.level, "overlap": pick.overlap,
                 "started_tick": state["n"], "finished_tick": state["n"],
                 "seconds": 0.0, "input_bytes": sum(s.on_disk_length for s in pick),
                 "group": describe_group(key)}
        for s in outputs:
            rec.register(s, rec._bands_cache)
        p, _m, _g = survey(state["live"], controller, shard_manager)
        rec.frame(state["n"], state["live"], list(outputs), list(pick), [entry], p, 0)

    run_to_quiescence(sstables, controller, shard_manager,
                      max_compactions=max_compactions, merge_yield=merge_yield,
                      trace=trace)
    return rec.document(state["n"] + 1)


def record_workload(sstables, workload, ticks, bytes_per_tick, controller, shard_manager,
                    title=None, tick_seconds=60.0, concurrent_compactors=2,
                    merge_yield=1.0):
    """A full workload run, one frame per tick."""
    rec = Recorder(controller, shard_manager, title, tick_seconds=tick_seconds,
                   kind="workload")
    rec.seed(sstables)
    res = run_workload(sstables, workload.on_tick, ticks, bytes_per_tick,
                       controller, shard_manager, merge_yield=merge_yield,
                       concurrent_compactors=concurrent_compactors,
                       tick_seconds=tick_seconds, recorder=rec)
    doc = rec.document(ticks)
    doc["meta"]["workload"] = workload.stats
    doc["meta"]["result"] = {
        "compactions": res.compactions,
        "bytes_written": res.bytes_written,
        "write_amplification": round(res.write_amplification, 4),
        "slot_utilisation": round(res.slot_utilisation, 4),
        "throughput_utilisation": round(res.throughput_utilisation, 4),
        "final_count": res.final_count,
    }
    return doc
