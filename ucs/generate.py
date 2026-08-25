"""Generate simulated SSTable metadata: shard-resident tables plus streamed ones.

Populations, matching what a repaired node actually holds:

* **resident** -- output of past UCS compactions, aligned to a shard boundary
  at the shard count UCS would have chosen for that density.
* **streamed** -- delivered by repair.  Cassandra has two streaming paths and
  they produce different bounds; see `streamed_mode` below.
* **flushed** -- memtable flushes, split at the flush-time shard count
  (createSSTableMultiWriter).

Every population carries repair state and a data directory, because
CompactionStrategyManager isolates SSTables by those before UCS ever sees them.
"""

import random
from dataclasses import dataclass, field

from .model import SSTable, clamp_token
from .units import parse_human_bytes

DEFAULT_BASE_TIMESTAMP = 1_700_000_000_000_000   # microseconds, fixed for reproducibility


def parse_fraction(value, num_local_ranges=1):
    """Accept 0.002, '1/512', '0.2%' or 'vnode' (== 1 / number of local ranges).

    'match[:factor]' is handled by the caller, which needs the resident density.
    """
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).strip().lower()
    if s == "vnode":
        return 1.0 / num_local_ranges
    if "/" in s:
        num, den = s.split("/", 1)
        return float(num) / float(den)
    if s.endswith("%"):
        return float(s[:-1]) / 100.0
    return float(s)


@dataclass
class GenConfig:
    # Resident (already-compacted, shard-aligned) data.
    resident_total: str = "2TiB"
    resident_bands: tuple = (1.0,)
    runs_per_band: int = 1
    resident_repair_state: str = "unrepaired"   # unrepaired | repaired

    # Streamed (repair) SSTables.
    streamed_count: int = 0
    streamed_size: str = "16MiB"
    streamed_span: str = "1/512"
    streamed_size_jitter: float = 0.0
    streamed_span_jitter: float = 0.0
    streamed_align: str = "random"              # random | shard
    streamed_coverage_metadata: bool = True
    # 'entire' == zero-copy entire-SSTable streaming: the receiver keeps the
    # sender's bounds and token-space coverage verbatim.
    # 'partial' == the deserialise-and-rewrite path: the receiver writes through
    # RangeAwareSSTableWriter, which uses the table's own multi-writer -- for UCS
    # that is ShardedMultiWriter, so output is split at the receiver's
    # flush-time shard boundaries.
    streamed_mode: str = "entire"               # entire | partial
    streamed_repair_state: str = "unrepaired"   # unrepaired | repaired | pending | transient
    streamed_repair_sessions: int = 1

    # Memtable flushes sitting in L0.
    flush_count: int = 0
    flush_size: str = "128MiB"
    flush_repair_state: str = "unrepaired"

    data_directories: int = 1
    seed: int = 1
    base_timestamp: int = DEFAULT_BASE_TIMESTAMP
    tags: dict = field(default_factory=dict)


def _repair_fields(state, session=None):
    """Map a repair-state name onto the SSTable fields CSM routes on."""
    if state == "repaired":
        return {"repaired_at": DEFAULT_BASE_TIMESTAMP, "pending_repair": None,
                "transient_repair": False}
    if state == "pending":
        return {"repaired_at": 0, "pending_repair": session or "session-0",
                "transient_repair": False}
    if state == "transient":
        return {"repaired_at": 0, "pending_repair": session or "session-0",
                "transient_repair": True}
    if state == "unrepaired":
        return {"repaired_at": 0, "pending_repair": None, "transient_repair": False}
    raise ValueError("unknown repair state %r" % state)


class _DirAssigner:
    """Cassandra picks the data directory from the SSTable's starting token."""

    def __init__(self, sm, count):
        self.count = max(1, count)
        self.sm = sm
        self.edges = sm.boundaries(self.count) if self.count > 1 else None

    def of(self, first_token):
        if self.edges is None:
            return 0
        return self.sm.shard_index_of(first_token, self.edges)


def _emit_run(sm, controller, total_bytes, ts, names, out, origin, repair,
              dirs, tags, shards=None):
    """Split `total_bytes` over the local range at UCS's shard count for it."""
    if total_bytes <= 0:
        return
    if shards is None:
        shards = controller.get_num_shards(total_bytes)
    edges = sm.boundaries(shards)
    total_cov = sm.local_space_coverage()
    for i in range(len(edges) - 1):
        first, last = sm.shard_bounds(edges, i)
        if last < first:
            continue
        cov = sm.range_spanned_bounds(first, last)
        size = int(round(total_bytes * (cov / total_cov))) if total_cov else 0
        if size <= 0:
            continue
        t = dict(tags)
        t.update({"shard": i, "shards_in_run": shards})
        out.append(SSTable(
            name=next(names), first=first, last=last, on_disk_length=size,
            token_space_coverage=cov, min_timestamp=ts, max_timestamp=ts,
            origin=origin, generation=1 if origin == "compacted" else 0,
            data_directory=dirs.of(first), tags=t, **repair))


def generate(cfg, controller, shard_manager):
    """Build the simulated SSTable set."""
    sm = shard_manager
    rng = random.Random(cfg.seed)
    names = (("gen-%d" % n) for n in iter(range(1, 1 << 30)))
    dirs = _DirAssigner(sm, cfg.data_directories)
    out = []

    # ---- resident, shard-aligned ------------------------------------------
    resident_total = parse_human_bytes(cfg.resident_total)
    bands = list(cfg.resident_bands) or [1.0]
    runs = max(1, int(cfg.runs_per_band))
    repair = _repair_fields(cfg.resident_repair_state)
    for band, fraction in enumerate(bands):
        band_bytes = resident_total * float(fraction)
        if band_bytes <= 0:
            continue
        for run in range(runs):
            _emit_run(sm, controller, band_bytes / runs,
                      cfg.base_timestamp + band * 1000 + run, names, out,
                      "compacted", repair, dirs, {"band": band, "run": run})

    # ---- flushed, split at the flush-time shard count ----------------------
    flush_size = parse_human_bytes(cfg.flush_size)
    if cfg.flush_count > 0 and flush_size > 0:
        frepair = _repair_fields(cfg.flush_repair_state)
        # createSSTableMultiWriter picks the shard count from the observed flush
        # density, not from the size of this particular flush.
        flush_shards = controller.flush_shard_count(sm)
        for f in range(cfg.flush_count):
            _emit_run(sm, controller, flush_size,
                      cfg.base_timestamp + 2_000_000 + f, names, out,
                      "flushed", frepair, dirs, {"flush": f},
                      shards=flush_shards)

    # ---- streamed by repair ------------------------------------------------
    streamed_size = parse_human_bytes(cfg.streamed_size)
    if cfg.streamed_count > 0 and streamed_size > 0:
        coverage = sm.local_space_coverage()
        spec = str(cfg.streamed_span).strip().lower()
        if spec.startswith("match"):
            # Span giving the streamed table the same density as the resident
            # data: the case where repair streamed the whole segment, so the
            # arrival is as dense as the data it was copied from.
            factor = float(spec.split(":", 1)[1]) if ":" in spec else 1.0
            if resident_total <= 0:
                raise ValueError("--streamed-span match requires resident data")
            base_span = streamed_size / ((resident_total / coverage) * factor) / coverage
        else:
            base_span = parse_fraction(cfg.streamed_span, len(sm.local_ranges))

        align_edges = None
        if cfg.streamed_align == "shard":
            align_edges = sm.boundaries(max(1, int(round(1.0 / base_span))))

        # The partial-stream path rewrites through the receiver's sharded
        # writer, whose shard count comes from the *flush* density.
        partial_edges = None
        if cfg.streamed_mode == "partial":
            partial_edges = sm.boundaries(controller.flush_shard_count(sm))

        for k in range(cfg.streamed_count):
            span = base_span
            if cfg.streamed_span_jitter:
                span *= 1.0 + rng.uniform(-cfg.streamed_span_jitter, cfg.streamed_span_jitter)
            span = min(max(span, 1e-12), 1.0)

            if align_edges is not None:
                i = rng.randrange(len(align_edges) - 1)
                first, last = sm.shard_bounds(align_edges, i)
            else:
                start_pos = rng.uniform(0.0, max(0.0, coverage - span * coverage))
                first = clamp_token(sm.position_to_token(start_pos))
                last = clamp_token(sm.position_to_token(min(coverage, start_pos + span * coverage)))
                if last <= first:
                    last = min(first + 1, clamp_token(first + 1))

            size = streamed_size
            if cfg.streamed_size_jitter:
                size = int(round(size * (1.0 + rng.uniform(
                    -cfg.streamed_size_jitter, cfg.streamed_size_jitter))))
            if size <= 0:
                continue

            session = "session-%d" % (k % max(1, cfg.streamed_repair_sessions))
            repair = _repair_fields(cfg.streamed_repair_state, session)
            sts = cfg.base_timestamp + 3_000_000 + k

            # Split at the receiver's shard boundaries for the partial path;
            # entire-SSTable streaming keeps the sender's single file.
            pieces = [(first, last)]
            if partial_edges is not None:
                pieces = []
                for i in range(len(partial_edges) - 1):
                    slo, shi = sm.shard_bounds(partial_edges, i)
                    plo, phi = max(slo, first), min(shi, last)
                    if phi >= plo:
                        pieces.append((plo, phi))
                if not pieces:
                    pieces = [(first, last)]

            whole_cov = sm.range_spanned_bounds(first, last)
            for pi, (plo, phi) in enumerate(pieces):
                cov = sm.range_spanned_bounds(plo, phi)
                psize = int(round(size * (cov / whole_cov))) if whole_cov > 0 else size
                if psize <= 0:
                    continue
                out.append(SSTable(
                    name=next(names), first=plo, last=phi, on_disk_length=psize,
                    token_space_coverage=cov if cfg.streamed_coverage_metadata else 0.0,
                    min_timestamp=sts, max_timestamp=sts,
                    origin="streamed", generation=0,
                    data_directory=dirs.of(plo),
                    tags={"repair_segment": k, "piece": pi,
                          "stream_mode": cfg.streamed_mode},
                    **repair))

    return out
