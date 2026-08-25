"""Insert and repair workload: what actually creates SSTables on a live node.

Models the three producers, so a steady-state run does not depend on hand-fed
arrivals:

* **inserts** -- a write rate fills a memtable; when it passes the flush
  threshold it flushes, split at the shard count
  `createSSTableMultiWriter` would use for the observed flush density.
* **repair** -- sessions run on a schedule, each covering some token segments.
  A session flushes the memtable first (Cassandra snapshots before repairing),
  then streams whatever fraction of each segment was out of sync.  Segment
  *size* is derived from the data actually living in the segment rather than
  supplied, so density is physically consistent by construction.
* **repair bookkeeping** -- see the two modes below.

Repair modes:

``full``
    Streamed data arrives unrepaired and nothing changes repair state, so every
    SSTable stays in one compaction group.

``incremental``
    Participating SSTables move to pending-repair for the session, which for a
    partially-covered SSTable means anticompaction: it is split into the covered
    part (pending) and the uncovered remainder (still unrepaired).  On session
    completion the pending set becomes repaired -- moving it into a *different*
    compaction group from any unrepaired data it overlaps.
"""

import random
from dataclasses import dataclass

from .model import SSTable, clamp_token
from .units import parse_human_bytes

DEFAULT_BASE_TIMESTAMP = 1_700_000_000_000_000


@dataclass
class WorkloadConfig:
    tick_seconds: float = 60.0

    # -- inserts --
    write_rate: str = "0B"                    # bytes per second
    memtable_flush_threshold: str = "1GiB"

    # -- repair --
    repair_mode: str = "none"                 # none | full | incremental
    repair_every: int = 0                     # ticks between sessions
    repair_segments: int = 1                  # segments per session
    repair_segment_span: str = "1/512"        # fraction of the local range each covers
    repair_out_of_sync: float = 1.0           # fraction of a segment's data streamed
    # What fraction of the segment the mismatched rows actually span.  1.0 means
    # they are scattered across the whole segment, so the arrival is
    # out_of_sync times *less* dense than the resident data.  Setting it to the
    # out-of-sync fraction means they are perfectly clustered, so the arrival is
    # as dense as the data it came from -- the case that strands.
    repair_mismatch_span: float = 1.0
    repair_duration: int = 1                  # ticks from session start to completion
    repair_flushes_memtable: bool = True
    repair_stream_mode: str = "entire"        # entire | partial
    repair_transient: bool = False
    anticompaction: bool = True               # incremental only
    repair_sweep: bool = True                 # advance through the ring, else random

    seed: int = 1
    base_timestamp: int = DEFAULT_BASE_TIMESTAMP


def _span_fraction(value, num_local_ranges=1):
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).strip().lower()
    if s == "vnode":
        return 1.0 / num_local_ranges
    if "/" in s:
        a, b = s.split("/", 1)
        return float(a) / float(b)
    if s.endswith("%"):
        return float(s[:-1]) / 100.0
    return float(s)


def bytes_in_range(live, sm, lo, hi):
    """How many bytes of `live` fall inside the inclusive token range [lo, hi]."""
    total = 0.0
    for s in live:
        if s.last < lo or s.first > hi:
            continue
        cov = sm.range_spanned_bounds(s.first, s.last)
        if cov <= 0:
            continue
        part = sm.range_spanned_bounds(max(s.first, lo), min(s.last, hi))
        total += s.on_disk_length * (part / cov)
    return total


class Workload:
    """Produces per-tick SSTable arrivals, removals and repair-state changes."""

    def __init__(self, cfg, controller, shard_manager):
        self.cfg = cfg
        self.controller = controller
        self.sm = shard_manager
        self.rng = random.Random(cfg.seed)
        self.memtable = 0.0
        self.sweep_pos = 0.0
        self.sessions = {}          # session id -> start tick
        self.n = 0
        self.stats = {"flushes": 0, "forced_flushes": 0, "sessions": 0,
                      "segments": 0, "streamed_bytes": 0, "flushed_bytes": 0,
                      "anticompacted": 0, "promoted": 0, "dropped": 0}

    # -- helpers ----------------------------------------------------------
    def _name(self, prefix):
        self.n += 1
        return "%s-%d" % (prefix, self.n)

    def _split_over_shards(self, total_bytes, edges, ts, origin, repair, tags):
        """Emit `total_bytes` split at the given shard edges, sized by coverage."""
        out = []
        cov_total = sum(self.sm.range_spanned_bounds(*self.sm.shard_bounds(edges, i))
                        for i in range(len(edges) - 1))
        for i in range(len(edges) - 1):
            first, last = self.sm.shard_bounds(edges, i)
            if last < first:
                continue
            cov = self.sm.range_spanned_bounds(first, last)
            size = int(round(total_bytes * (cov / cov_total))) if cov_total else 0
            if size <= 0:
                continue
            t = dict(tags)
            t["shard"] = i
            out.append(SSTable(name=self._name(origin[:3]), first=first, last=last,
                               on_disk_length=size, token_space_coverage=cov,
                               min_timestamp=ts, max_timestamp=ts, origin=origin,
                               generation=0, tags=t, **repair))
        return out

    def _flush(self, tick, forced=False):
        """Flush the memtable, as createSSTableMultiWriter would shard it."""
        if self.memtable <= 0:
            return []
        size = self.memtable
        self.memtable = 0.0
        edges = self.sm.boundaries(self.controller.flush_shard_count(self.sm))
        self.stats["flushes"] += 1
        self.stats["flushed_bytes"] += int(size)
        if forced:
            self.stats["forced_flushes"] += 1
        return self._split_over_shards(
            size, edges, self.cfg.base_timestamp + tick,
            "flushed", {"repaired_at": 0, "pending_repair": None,
                        "transient_repair": False},
            {"tick": tick, "forced": forced})

    def _segment_ranges(self, span):
        """The token ranges this session repairs."""
        coverage = self.sm.local_space_coverage()
        width = span * coverage
        out = []
        for _ in range(max(1, self.cfg.repair_segments)):
            if self.cfg.repair_sweep:
                start = self.sweep_pos % max(coverage - width, 1e-12)
                self.sweep_pos += width
            else:
                start = self.rng.uniform(0.0, max(0.0, coverage - width))
            lo = clamp_token(self.sm.position_to_token(start))
            hi = clamp_token(self.sm.position_to_token(min(coverage, start + width)))
            if hi <= lo:
                hi = clamp_token(lo + 1)
            out.append((lo, hi))
        return out

    def _anticompact(self, live, compacting, lo, hi, session):
        """Split unrepaired SSTables at the repair range, as incremental repair does.

        The covered part joins the session's pending group; the remainder stays
        unrepaired.  An SSTable already locked by a compaction is skipped.
        """
        added, removed = [], []
        for s in live:
            if s.pending_repair is not None or s.repaired_at > 0:
                continue
            if s in compacting or s.last < lo or s.first > hi:
                continue
            cov = self.sm.range_spanned_bounds(s.first, s.last)
            if cov <= 0:
                continue
            spans = []
            if s.first < lo:
                spans.append((s.first, lo - 1, False))
            spans.append((max(s.first, lo), min(s.last, hi), True))
            if s.last > hi:
                spans.append((hi + 1, s.last, False))
            if len(spans) == 1:
                # Wholly contained: no split, it just changes group.
                s.pending_repair = session
                s.transient_repair = self.cfg.repair_transient
                continue
            removed.append(s)
            self.stats["anticompacted"] += 1
            for a, b, covered in spans:
                if b < a:
                    continue
                pcov = self.sm.range_spanned_bounds(a, b)
                size = int(round(s.on_disk_length * (pcov / cov)))
                if size <= 0:
                    continue
                added.append(SSTable(
                    name=self._name("ac"), first=a, last=b, on_disk_length=size,
                    token_space_coverage=pcov, min_timestamp=s.min_timestamp,
                    max_timestamp=s.max_timestamp, origin=s.origin,
                    generation=s.generation,
                    repaired_at=0,
                    pending_repair=session if covered else None,
                    transient_repair=self.cfg.repair_transient if covered else False,
                    data_directory=s.data_directory,
                    tags=dict(s.tags, anticompacted=True)))
        return added, removed

    def _finish_sessions(self, tick, live, compacting):
        """Promote completed sessions; drop successful transient data."""
        added, removed = [], []
        done = [sid for sid, start in self.sessions.items()
                if tick - start >= self.cfg.repair_duration]
        if not done:
            return added, removed
        done = set(done)
        for s in live:
            if s.pending_repair not in done or s in compacting:
                continue
            if s.transient_repair:
                removed.append(s)
                self.stats["dropped"] += 1
                continue
            s.repaired_at = self.cfg.base_timestamp + tick
            s.pending_repair = None
            self.stats["promoted"] += 1
        # Only retire a session once nothing is still pending on it.
        still = {s.pending_repair for s in live if s.pending_repair is not None}
        for sid in done:
            if sid not in still:
                self.sessions.pop(sid, None)
        return added, removed

    # -- the per-tick hook -------------------------------------------------
    def on_tick(self, tick, live, compacting):
        cfg = self.cfg
        added, removed = [], []

        # Repair bookkeeping runs before normal compaction (CSM does the same).
        a, r = self._finish_sessions(tick, live, compacting)
        added += a
        removed += r

        # Inserts accumulate in the memtable and flush when it fills.
        rate = parse_human_bytes(cfg.write_rate)
        self.memtable += rate * cfg.tick_seconds
        threshold = parse_human_bytes(cfg.memtable_flush_threshold)
        if threshold > 0 and self.memtable >= threshold:
            added += self._flush(tick)

        running = (cfg.repair_mode != "none" and cfg.repair_every
                   and tick % cfg.repair_every == 0)
        if not running:
            return added, removed

        # A repair session snapshots first, so it forces a flush of whatever is
        # in the memtable -- however little that is.
        if cfg.repair_flushes_memtable:
            added += self._flush(tick, forced=True)

        session = "s%d" % tick
        incremental = cfg.repair_mode == "incremental"
        if incremental:
            self.sessions[session] = tick
        self.stats["sessions"] += 1

        repair_fields = ({"repaired_at": 0, "pending_repair": session,
                          "transient_repair": cfg.repair_transient}
                         if incremental else
                         {"repaired_at": 0, "pending_repair": None,
                          "transient_repair": False})

        span = _span_fraction(cfg.repair_segment_span, len(self.sm.local_ranges))
        # Streamed rows cannot occupy less span than their share of the data.
        mismatch = min(1.0, max(cfg.repair_mismatch_span, cfg.repair_out_of_sync))
        partial_edges = (self.sm.boundaries(self.controller.flush_shard_count(self.sm))
                         if cfg.repair_stream_mode == "partial" else None)
        # Anticompaction must see the pre-session live set.
        snapshot = list(live) + added

        for lo, hi in self._segment_ranges(span):
            self.stats["segments"] += 1
            in_range = bytes_in_range(snapshot, self.sm, lo, hi)
            streamed = in_range * cfg.repair_out_of_sync
            # Narrow the written range to the span the mismatched rows occupy.
            width = hi - lo + 1
            shi = clamp_token(lo + max(1, int(width * mismatch)) - 1)
            if streamed >= 1:
                pieces = [(lo, shi)]
                if partial_edges is not None:
                    pieces = []
                    for i in range(len(partial_edges) - 1):
                        elo, ehi = self.sm.shard_bounds(partial_edges, i)
                        plo, phi = max(elo, lo), min(ehi, shi)
                        if phi >= plo:
                            pieces.append((plo, phi))
                    pieces = pieces or [(lo, shi)]
                whole = self.sm.range_spanned_bounds(lo, shi)
                for plo, phi in pieces:
                    cov = self.sm.range_spanned_bounds(plo, phi)
                    size = int(round(streamed * (cov / whole))) if whole > 0 else int(streamed)
                    if size <= 0:
                        continue
                    self.stats["streamed_bytes"] += size
                    added.append(SSTable(
                        name=self._name("rep"), first=plo, last=phi,
                        on_disk_length=size, token_space_coverage=cov,
                        min_timestamp=cfg.base_timestamp + tick,
                        max_timestamp=cfg.base_timestamp + tick,
                        origin="streamed", generation=0,
                        tags={"session": session, "tick": tick},
                        **repair_fields))

            if incremental and cfg.anticompaction:
                a, r = self._anticompact(snapshot, compacting, lo, hi, session)
                added += a
                removed += r
                gone = set(r)
                snapshot = [x for x in snapshot if x not in gone] + a

        # A piece created earlier in this tick can be split again by a later
        # segment.  Such a piece was never in `live`, so it must not be reported
        # as either added or removed -- otherwise the live set inflates.
        created = set(map(id, added))
        dropped = set(map(id, removed))
        return ([a for a in added if id(a) not in dropped],
                [r for r in removed if id(r) not in created])
