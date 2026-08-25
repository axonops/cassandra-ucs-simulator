"""Command line: gen / analyze / simulate / sweep."""

import argparse
import itertools
import json
import os
import sys

from .controller import Controller, UCSOptions
from .generate import GenConfig, generate
from .model import SSTable, describe_group, group_sstables
from .shards import ShardManager, WeightedRange, vnode_ranges, whole_ring
from .simulate import run_to_quiescence, run_workload, survey
from .strategy import UnifiedCompactionStrategy
from .units import parse_human_bytes, pretty_bytes


# ------------------------------------------------------------ shared args ---

def add_common(p):
    p.add_argument("--schema", metavar="FILE|CQL",
                   help="CQL schema to take table options from: a file, '-' for stdin, "
                        "or a literal CREATE TABLE statement. Accepts DESCRIBE TABLE "
                        "output directly. --set overrides anything it supplies.")
    p.add_argument("--table", metavar="KS.NAME",
                   help="which table to use when the schema defines several")
    p.add_argument("--nodes", type=int, default=0, metavar="N",
                   help="cluster size; with the keyspace RF from --schema this sets the "
                        "node's owned token fraction (RF/N)")
    p.add_argument("--num-tokens", type=int, default=16, metavar="N",
                   help="vnodes per node, used with --nodes (default 16)")
    p.add_argument("--set", action="append", default=[], metavar="OPT=VALUE",
                   help="UCS table option, repeatable (e.g. --set scaling_parameters='T4, T4, N'). "
                        "Overrides both --schema and options persisted in the state file.")
    p.add_argument("--local-ranges", default="whole", metavar="SPEC",
                   help="'whole' (default) or 'vnodes:N[:owned_fraction]'; overrides "
                        "anything derived from --schema and --nodes")
    p.add_argument("--flush-size", default=None, metavar="SIZE",
                   help="the table's observed flushSizeOnDisk. Sets the base of the "
                        "density hierarchy and therefore every level boundary, so supply "
                        "the real value; unset means Cassandra's pre-first-flush 1MiB floor.")
    p.add_argument("--seed", type=int, default=0, help="RNG seed (default 0)")


def load_schema_for(args):
    """Parse --schema once and cache it on args.  Returns (table, keyspace)."""
    if not getattr(args, "schema", None):
        return None, None
    cached = getattr(args, "_schema_cache", None)
    if cached is None:
        from .schema import SchemaError, load_schema, schema_notes
        try:
            table, keyspace = load_schema(args.schema, args.table)
        except SchemaError as e:
            raise SystemExit("schema: %s" % e)
        except OSError as e:
            raise SystemExit("schema: cannot read %s (%s)" % (args.schema, e))
        cached = (table, keyspace)
        args._schema_cache = cached
        for note in schema_notes(table, keyspace):
            sys.stderr.write("note: %s\n" % note)
    return cached


def schema_options(args):
    """UCS options taken from --schema, or None."""
    table, _ks = load_schema_for(args)
    if table is None:
        return None
    from .schema import SchemaError, ucs_options_from_table
    try:
        opts, ignored = ucs_options_from_table(table)
    except SchemaError as e:
        raise SystemExit("schema: %s" % e)
    if ignored:
        sys.stderr.write("note: ignoring compaction option(s) not used by UCS: %s\n"
                         % ", ".join(sorted(ignored)))
    return opts


def build_options(args, persisted=None, overrides=None):
    """Precedence: persisted state < --schema < --set < explicit overrides."""
    d = {}
    if persisted:
        d.update({k: v for k, v in persisted.items() if k != "class"})
    from_schema = schema_options(args)
    if from_schema:
        d.update(from_schema)
    for item in args.set:
        if "=" not in item:
            raise SystemExit("--set expects OPT=VALUE, got %r" % item)
        k, v = item.split("=", 1)
        d[k.strip()] = v.strip()
    if overrides:
        d.update(overrides)
    return UCSOptions.from_dict(d)


def build_shard_manager(spec, args=None):
    """Build the local ranges, deriving them from the schema when asked to.

    An explicit --local-ranges always wins; otherwise, if --nodes is given and
    the schema carries a keyspace RF, the node owns RF/N of the ring spread
    over num_tokens*RF vnode ranges.
    """
    spec = (spec or "whole").strip()
    if spec == "whole" and args is not None and getattr(args, "nodes", 0):
        _table, keyspace = load_schema_for(args)
        rf = keyspace.replication_factor() if keyspace else None
        if rf:
            if args.nodes < rf:
                raise SystemExit("--nodes %d is below the keyspace RF of %d"
                                 % (args.nodes, rf))
            frac = min(1.0, float(rf) / args.nodes)
            ranges = max(1, args.num_tokens * rf)
            sys.stderr.write("note: RF %d over %d nodes -> this node owns %.3f of the "
                             "ring in %d ranges\n" % (rf, args.nodes, frac, ranges))
            return ShardManager(vnode_ranges(ranges, frac))
        sys.stderr.write("note: --nodes given but no keyspace replication in the "
                         "schema; using the whole ring\n")
    if spec == "whole":
        return ShardManager(whole_ring())
    if spec.startswith("vnodes:"):
        parts = spec.split(":")
        n = int(parts[1])
        frac = float(parts[2]) if len(parts) > 2 else 1.0
        return ShardManager(vnode_ranges(n, frac))
    raise SystemExit("unrecognised --local-ranges %r" % spec)


def resolve_flush_size(args, doc=None):
    """CLI --flush-size wins; otherwise the value the state file was built with."""
    if args.flush_size is not None:
        return parse_human_bytes(args.flush_size)
    if doc:
        v = doc.get("meta", {}).get("flush_size_bytes")
        if v:
            return int(v)
    return None


def build_controller(args, doc=None, overrides=None):
    persisted = (doc or {}).get("ucs_options") if doc else None
    return Controller(build_options(args, persisted, overrides),
                      flush_size_bytes=resolve_flush_size(args, doc))


def warn_flush_size(controller):
    if not controller.flush_size_known:
        sys.stderr.write(
            "warning: observed flush size not supplied (--flush-size); using Cassandra's\n"
            "         pre-first-flush 1MiB floor. This sets every density level boundary --\n"
            "         supply the table's real flushSizeOnDisk before trusting these levels.\n")


# ------------------------------------------------------------------ io -----

def write_state(path, sstables, sm, controller, meta=None):
    m = dict(meta or {})
    if controller.flush_size_known:
        m["flush_size_bytes"] = int(controller._observed_flush_size)
    doc = {
        "meta": m,
        "ucs_options": controller.options.as_dict(),
        "local_ranges": [{"left": r.left, "right": r.right, "weight": r.weight}
                         for r in sm.local_ranges],
        "sstables": [s.to_json() for s in sstables],
    }
    if path == "-":
        json.dump(doc, sys.stdout, indent=2)
        sys.stdout.write("\n")
    else:
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(path, "w") as f:
            json.dump(doc, f, indent=2)


def read_state(path):
    with open(path) as f:
        doc = json.load(f)
    return [SSTable.from_json(d) for d in doc["sstables"]], doc


def shard_manager_from_state(doc, fallback_spec, args=None):
    lr = doc.get("local_ranges")
    if not lr:
        return build_shard_manager(fallback_spec, args)
    return ShardManager([WeightedRange(int(r["left"]), int(r["right"]),
                                       float(r.get("weight", 1.0))) for r in lr])


# --------------------------------------------------------------- reports ---

def print_levels(levels, sm, show_sstables=0, indent="  "):
    print("%s%-5s %-4s %-4s %-4s %12s %12s %9s %8s" %
          (indent, "level", "W", "T", "F", "min density", "max density", "sstables", "overlap"))
    for l in levels:
        if not l.sstables and l.max_overlap < 0:
            continue
        print("%s%-5d %-4d %-4d %-4d %12s %12s %9d %8s" %
              (indent, l.index, l.scaling_parameter, l.threshold, l.fanout,
               pretty_bytes(l.min), pretty_bytes(l.max), len(l.sstables),
               l.max_overlap if l.max_overlap >= 0 else "-"))
        if show_sstables and l.sstables:
            for s in sorted(l.sstables, key=lambda x: x.first)[:show_sstables]:
                print("%s      %-14s %-10s %12s  span=%.3g  density=%s"
                      % (indent, s.name, s.origin, pretty_bytes(s.on_disk_length),
                         sm.range_spanned(s), pretty_bytes(sm.density(s))))
            if len(l.sstables) > show_sstables:
                print("%s      ... %d more" % (indent, len(l.sstables) - show_sstables))


def print_groups(sstables, controller, sm, seed):
    groups = group_sstables(sstables)
    print("compaction groups (CompactionStrategyManager isolation): %d" % len(groups))
    for key, members in groups.items():
        pending, max_ovl, _ = survey(members, controller, sm, seed)
        print("  %-38s %6d sstables  %10s  pending %-5d max overlap %d"
              % (describe_group(key), len(members),
                 pretty_bytes(sum(s.on_disk_length for s in members)), pending, max_ovl))
    if len(groups) > 1:
        print("  note: SSTables in different groups can never compact together.")
    return groups


def _fmt_duration(seconds):
    if seconds < 90:
        return "%.0fs" % seconds
    if seconds < 5400:
        return "%.1fm" % (seconds / 60.0)
    return "%.1fh" % (seconds / 3600.0)


SIZE_BUCKETS = ((1 << 30, "< 1GiB"), (8 << 30, "1-8GiB"),
                (64 << 30, "8-64GiB"), (float("inf"), ">= 64GiB"))


def print_compaction_durations(res, compactors):
    """How long compactions took, split by how much they had to read."""
    log = res.compaction_log
    print("compaction durations (%d completed, %d concurrent slots, %s per tick):"
          % (len(log), compactors, _fmt_duration(res.tick_seconds)))
    print("  %-10s %6s %12s %12s %12s %10s" %
          ("input size", "count", "median", "longest", "median read", "outputs"))
    rest = sorted(log, key=lambda r: r["input_bytes"])
    lo = 0
    for hi, label in SIZE_BUCKETS:
        rows = [r for r in rest if lo <= r["input_bytes"] < hi]
        lo = hi
        if not rows:
            continue
        secs = sorted(r["seconds"] for r in rows)
        reads = sorted(r["input_bytes"] for r in rows)
        outs = sorted(r["outputs"] for r in rows)
        print("  %-10s %6d %12s %12s %12s %10d" %
              (label, len(rows), _fmt_duration(secs[len(secs) // 2]),
               _fmt_duration(secs[-1]), pretty_bytes(reads[len(reads) // 2]),
               outs[len(outs) // 2]))
    longest = max(log, key=lambda r: r["seconds"])
    print("  longest single compaction: %s reading %s from %d sstables (level %d, %s)"
          % (_fmt_duration(longest["seconds"]), pretty_bytes(longest["input_bytes"]),
             longest["inputs"], longest["level"], longest["group"]))
    print("  compactor slots busy %.0f%% of the time; throughput budget used %.0f%%"
          % (res.slot_utilisation * 100, res.throughput_utilisation * 100))
    still = res.in_flight_at_end
    if still:
        print("  %d compaction(s) still running when the run ended" % still)


def origin_breakdown(sstables):
    counts = {}
    for s in sstables:
        e = counts.setdefault(s.origin, [0, 0])
        e[0] += 1
        e[1] += s.on_disk_length
    return counts


def print_origins(title, sstables):
    print("%s:" % title)
    for origin, (n, b) in sorted(origin_breakdown(sstables).items()):
        print("  %-10s %6d sstables  %12s" % (origin, n, pretty_bytes(b)))


# ------------------------------------------------------------- commands ----

def cmd_gen(args):
    sm = build_shard_manager(args.local_ranges, args)
    controller = build_controller(args)
    warn_flush_size(controller)
    cfg = GenConfig(
        resident_total=args.resident_total,
        resident_bands=tuple(float(x) for x in args.resident_bands.split(",")),
        runs_per_band=args.runs_per_band,
        resident_repair_state=args.resident_repair_state,
        streamed_count=args.streamed_count,
        streamed_size=args.streamed_size,
        streamed_span=args.streamed_span,
        streamed_size_jitter=args.streamed_size_jitter,
        streamed_span_jitter=args.streamed_span_jitter,
        streamed_align=args.streamed_align,
        streamed_coverage_metadata=not args.no_coverage_metadata,
        streamed_mode=args.streamed_mode,
        streamed_repair_state=args.streamed_repair_state,
        streamed_repair_sessions=args.streamed_repair_sessions,
        flush_count=args.flush_count,
        flush_size=args.flush_size_bytes,
        flush_repair_state=args.flush_repair_state,
        data_directories=args.data_directories,
        seed=args.seed,
    )
    sstables = generate(cfg, controller, sm)
    meta = {"generator": {k: str(v) for k, v in vars(args).items()
                          if k not in ("func", "set")}}
    write_state(args.output, sstables, sm, controller, meta)

    if args.output != "-":
        print("wrote %d sstables (%s) to %s"
              % (len(sstables), pretty_bytes(sum(s.on_disk_length for s in sstables)),
                 args.output))
        print_origins("population", sstables)
        print()
        print_groups(sstables, controller, sm, args.seed)


def cmd_analyze(args):
    sstables, doc = read_state(args.input)
    sm = shard_manager_from_state(doc, args.local_ranges, args)
    controller = build_controller(args, doc)
    warn_flush_size(controller)

    table, _ks = load_schema_for(args)
    if table is not None:
        print("table:              %s" % table.full_name)
    print("scaling_parameters: %s" % controller.options.scaling_parameters)
    print("                    target=%s min=%s base_shards=%d growth=%s max_to_compact=%s"
          % (controller.options.target_sstable_size, controller.options.min_sstable_size,
             controller.base_shard_count, controller.sstable_growth,
             controller.options.max_sstables_to_compact))
    print("observed flush size: %s%s"
          % (pretty_bytes(controller.get_flush_size_bytes()),
             "" if controller.flush_size_known else "  (UNKNOWN -- 1MiB floor)"))
    print("sstables:           %d  (%s)"
          % (len(sstables), pretty_bytes(sum(s.on_disk_length for s in sstables))))
    print()
    groups = print_groups(sstables, controller, sm, args.seed)
    print()
    print_origins("population", sstables)

    total_pending = 0
    for key, members in groups.items():
        strategy = UnifiedCompactionStrategy(controller, sm, seed=args.seed)
        pick, pending, levels = strategy.get_next_compaction_pick(members)
        total_pending += pending
        print()
        print("group %s -- pending %d" % (describe_group(key), pending))
        print_levels(levels, sm, show_sstables=args.show_sstables)
        if pick is None:
            print("  next pick: NONE -- UCS considers this group fully compacted")
        else:
            print("  next pick: level %d, overlap %d, %d sstables (%s)"
                  % (pick.level, pick.overlap, len(pick),
                     pretty_bytes(sum(s.on_disk_length for s in pick))))
    print()
    print("estimated pending compactions across all groups "
          "(nodetool compactionstats): %d" % total_pending)


def _trace_printer():
    def trace(i, pick, outputs, pending, group):
        print("  [%5d] %-24s level %-2d overlap %-3d %4d in (%10s) -> %3d out (%10s)"
              % (i, describe_group(group), pick.level, pick.overlap, len(pick),
                 pretty_bytes(sum(s.on_disk_length for s in pick)),
                 len(outputs), pretty_bytes(sum(s.on_disk_length for s in outputs))))
    return trace


def _make_workload(args, controller, sm):
    from .workload import Workload, WorkloadConfig
    return Workload(WorkloadConfig(
        tick_seconds=args.tick_seconds,
        write_rate=args.write_rate,
        memtable_flush_threshold=args.memtable_flush_threshold,
        repair_mode=args.repair_mode,
        repair_every=args.repair_every,
        repair_segments=args.repair_segments,
        repair_segment_span=args.repair_segment_span,
        repair_out_of_sync=args.repair_out_of_sync,
        repair_mismatch_span=args.repair_mismatch_span,
        repair_duration=args.repair_duration,
        repair_flushes_memtable=not args.no_repair_flush,
        repair_stream_mode=args.repair_stream_mode,
        repair_transient=args.repair_transient,
        anticompaction=not args.no_anticompaction,
        repair_sweep=not args.repair_random,
        seed=args.seed,
    ), controller, sm)


def cmd_simulate(args):
    sstables, doc = read_state(args.input)
    sm = shard_manager_from_state(doc, args.local_ranges, args)
    controller = build_controller(args, doc)
    warn_flush_size(controller)

    workload = None
    if args.ticks:
        workload = _make_workload(args, controller, sm)
        bytes_per_tick = (None if args.compaction_throughput <= 0
                          else args.compaction_throughput * (1 << 20) * args.tick_seconds)
        res = run_workload(sstables, workload.on_tick, args.ticks, bytes_per_tick,
                           controller, sm, seed=args.seed,
                           merge_yield=args.merge_yield,
                           concurrent_compactors=args.concurrent_compactors,
                           tick_seconds=args.tick_seconds)
        res.workload_stats = workload.stats
    else:
        res = run_to_quiescence(sstables, controller, sm, seed=args.seed,
                                max_compactions=args.max_compactions,
                                merge_yield=args.merge_yield,
                                trace=_trace_printer() if args.trace else None)

    print("scaling_parameters: %s   target=%s  growth=%s  base_shards=%d  max_to_compact=%s"
          % (controller.options.scaling_parameters, controller.options.target_sstable_size,
             controller.sstable_growth, controller.base_shard_count,
             controller.options.max_sstables_to_compact))
    print("observed flush size:%s%s" % (pretty_bytes(controller.get_flush_size_bytes()),
                                        "" if controller.flush_size_known else "  (UNKNOWN)"))
    print("stopped:            %s" % res.stopped_reason)
    print("sstable count:      %d -> %d" % (res.initial_count, res.final_count))
    print("live bytes:         %s -> %s" % (pretty_bytes(res.initial_bytes),
                                            pretty_bytes(res.final_bytes)))
    if res.ingested_count:
        print("ingested:           %d sstables (%s)"
              % (res.ingested_count, pretty_bytes(res.ingested_bytes)))
    print("pending (estimated) %d -> %d" % (res.initial_pending, res.final_pending))
    print("max overlap:        %d -> %d" % (res.initial_max_overlap, res.final_max_overlap))
    print("compactions run:    %d  (%d sstables read)" % (res.compactions, res.sstables_read))
    if res.in_flight_at_end:
        print("still in flight:    %d compaction(s)" % res.in_flight_at_end)
    if res.workload_stats:
        w = res.workload_stats
        print("inserts:            %d flushes (%s), %d of them forced by repair"
              % (w["flushes"], pretty_bytes(w["flushed_bytes"]), w["forced_flushes"]))
        print("repair:             %d sessions, %d segments, %s streamed"
              % (w["sessions"], w["segments"], pretty_bytes(w["streamed_bytes"])))
        if w["anticompacted"] or w["promoted"] or w["dropped"]:
            print("                    %d anticompacted, %d promoted to repaired, "
                  "%d transient dropped"
                  % (w["anticompacted"], w["promoted"], w["dropped"]))
    print("bytes read/written: %s / %s   write amplification %.2fx"
          % (pretty_bytes(res.bytes_read), pretty_bytes(res.bytes_written),
             res.write_amplification))
    print()
    print("final population by origin:")
    for origin, n in sorted(res.final_by_origin.items()):
        print("  %-10s %6d" % (origin, n))
    print("original sstables never compacted (stranded):")
    if res.original_survivors:
        for origin, n in sorted(res.original_survivors.items()):
            print("  %-10s %6d" % (origin, n))
    else:
        print("  none")
    if res.compaction_log:
        print()
        print_compaction_durations(res, args.concurrent_compactors)
    print()
    for key, levels in res.groups.items():
        print("group %s" % describe_group(key))
        print_levels(levels, sm)

    if args.output:
        write_state(args.output, res.live, sm, controller,
                    {"from": args.input, "compactions": res.compactions})
    if args.compaction_log:
        import csv as _csv
        with open(args.compaction_log, "w", newline="") as f:
            fields = ["started_tick", "finished_tick", "active_ticks", "seconds",
                      "input_bytes", "inputs", "outputs", "level", "overlap", "group"]
            w = _csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            w.writeheader()
            w.writerows(res.compaction_log)
        print("\nwrote compaction log to %s" % args.compaction_log)
    if args.series:
        with open(args.series, "w") as f:
            f.write("step,live_sstables,pending\n")
            for step, live, pending in res.series:
                f.write("%d,%d,%d\n" % (step, live, pending))
        print("\nwrote series to %s" % args.series)


def cmd_serve(args):
    sstables, doc = read_state(args.input)
    sm = shard_manager_from_state(doc, args.local_ranges, args)
    controller = build_controller(args, doc)
    warn_flush_size(controller)
    from .record import record_drain, record_snapshot, record_workload
    from .server import serve

    table, _ks = load_schema_for(args)
    title = args.title or (table.full_name if table else os.path.basename(args.input))

    if args.ticks:
        workload = _make_workload(args, controller, sm)
        bytes_per_tick = (None if args.compaction_throughput <= 0
                          else args.compaction_throughput * (1 << 20) * args.tick_seconds)
        print("running %d ticks..." % args.ticks)
        rec = record_workload(sstables, workload, args.ticks, bytes_per_tick,
                              controller, sm, title=title,
                              tick_seconds=args.tick_seconds,
                              concurrent_compactors=args.concurrent_compactors,
                              merge_yield=args.merge_yield)
    elif args.drain:
        print("draining to quiescence...")
        rec = record_drain(sstables, controller, sm, title=title,
                           max_compactions=args.max_compactions,
                           merge_yield=args.merge_yield)
    else:
        rec = record_snapshot(sstables, controller, sm, title=title)

    if args.recording:
        with open(args.recording, "w") as f:
            json.dump(rec, f, separators=(",", ":"))
        print("wrote recording to %s (%d KiB)"
              % (args.recording, os.path.getsize(args.recording) // 1024))
    serve(rec, port=args.port, host=args.host, open_browser=not args.no_browser)


def cmd_sweep(args):
    sstables, doc = read_state(args.input)
    sm = shard_manager_from_state(doc, args.local_ranges, args)

    grid = []
    for spec in args.vary:
        if "=" not in spec:
            raise SystemExit("--vary expects OPT=v1;v2;..., got %r" % spec)
        k, vs = spec.split("=", 1)
        grid.append([(k.strip(), v.strip()) for v in vs.split(";")])
    if not grid:
        raise SystemExit("sweep needs at least one --vary")

    rows = []
    for combo in itertools.product(*grid):
        overrides = dict(combo)
        try:
            controller = build_controller(args, doc, overrides)
        except Exception as e:
            rows.append((overrides, None, str(e)))
            continue
        res = run_to_quiescence(list(sstables), controller, sm, seed=args.seed,
                                max_compactions=args.max_compactions,
                                merge_yield=args.merge_yield)
        rows.append((overrides, res, None))

    keys = [g[0][0] for g in grid]
    header = keys + ["sstables", "pending", "max_ovl", "compactions", "WA",
                     "streamed_left", "stopped"]
    widths = [max(len(str(h)), 12) for h in header]
    print("  ".join(str(h).ljust(w) for h, w in zip(header, widths)))
    print("  ".join("-" * w for w in widths))
    for overrides, res, err in rows:
        vals = [overrides[k] for k in keys]
        if res is None:
            vals += ["-", "-", "-", "-", "-", "-", "ERROR: %s" % err]
        else:
            vals += ["%d->%d" % (res.initial_count, res.final_count),
                     "%d" % res.final_pending, "%d" % res.final_max_overlap,
                     "%d" % res.compactions, "%.2fx" % res.write_amplification,
                     "%d" % res.original_survivors.get("streamed", 0),
                     res.stopped_reason]
        print("  ".join(str(v).ljust(w) for v, w in zip(vals, widths)))

    if args.csv:
        with open(args.csv, "w") as f:
            f.write(",".join(header) + "\n")
            for overrides, res, err in rows:
                vals = [overrides[k] for k in keys]
                if res is None:
                    vals += ["", "", "", "", "", "", "ERROR"]
                else:
                    vals += [res.final_count, res.final_pending, res.final_max_overlap,
                             res.compactions, "%.4f" % res.write_amplification,
                             res.original_survivors.get("streamed", 0), res.stopped_reason]
                f.write(",".join('"%s"' % v for v in vals) + "\n")
        print("\nwrote %s" % args.csv)


# ------------------------------------------------------------------ main ---

REPAIR_STATES = ("unrepaired", "repaired", "pending", "transient")


def add_workload_args(p):
    """Insert and repair workload flags, shared by `simulate` and `serve`."""
    # -- inserts --
    p.add_argument("--write-rate", default="0B", metavar="BYTES_PER_SEC",
                   help="insert rate, e.g. 20MiB. Fills a memtable that flushes "
                        "when it passes --memtable-flush-threshold.")
    p.add_argument("--memtable-flush-threshold", default="1GiB")
    # -- repair --
    p.add_argument("--repair-mode", choices=("none", "full", "incremental"),
                   default="none",
                   help="'full' leaves everything unrepaired in one compaction group; "
                        "'incremental' moves participating SSTables to pending-repair "
                        "(anticompacting partially-covered ones) and promotes them to "
                        "repaired on completion, into a different group")
    p.add_argument("--repair-every", type=int, default=0, metavar="TICKS")
    p.add_argument("--repair-segments", type=int, default=1,
                   help="token segments repaired per session")
    p.add_argument("--repair-segment-span", default="1/512",
                   help="fraction of the local range each segment covers")
    p.add_argument("--repair-out-of-sync", type=float, default=1.0,
                   help="fraction of a segment's data that is streamed (1.0 = all of it, "
                        "which makes arrivals as dense as the resident data)")
    p.add_argument("--repair-mismatch-span", type=float, default=1.0,
                   help="fraction of the segment the mismatched rows span. 1.0 = "
                        "scattered (arrival is less dense than resident data); set it "
                        "equal to --repair-out-of-sync for clustered mismatches, which "
                        "makes the arrival as dense as the resident data")
    p.add_argument("--repair-duration", type=int, default=1, metavar="TICKS",
                   help="ticks from session start to completion")
    p.add_argument("--repair-stream-mode", choices=("entire", "partial"), default="entire")
    p.add_argument("--repair-transient", action="store_true")
    p.add_argument("--no-repair-flush", action="store_true",
                   help="do not flush the memtable at the start of each session")
    p.add_argument("--no-anticompaction", action="store_true",
                   help="incremental mode: do not split partially-covered SSTables")
    p.add_argument("--repair-random", action="store_true",
                   help="place segments randomly instead of sweeping the ring")


def main(argv=None):
    ap = argparse.ArgumentParser(
        prog="ucs_sim",
        description="Simulate Cassandra 5.0 Unified Compaction Strategy on synthetic SSTables.")
    sub = ap.add_subparsers(dest="command", required=True)

    g = sub.add_parser("gen", help="generate simulated SSTable metadata as JSON")
    add_common(g)
    g.add_argument("-o", "--output", default="sstables.json", help="output JSON ('-' for stdout)")
    g.add_argument("--resident-total", default="2TiB", help="total already-compacted data")
    g.add_argument("--resident-bands", default="1.0",
                   help="comma-separated fractions of resident data per density band")
    g.add_argument("--runs-per-band", type=int, default=1)
    g.add_argument("--resident-repair-state", choices=REPAIR_STATES, default="unrepaired")
    g.add_argument("--streamed-count", type=int, default=0)
    g.add_argument("--streamed-size", default="16MiB")
    g.add_argument("--streamed-span", default="1/512",
                   help="token span of each streamed sstable: 0.002, '1/512', '0.2%%', "
                        "'vnode', or 'match[:factor]' (same density as the resident data)")
    g.add_argument("--streamed-size-jitter", type=float, default=0.0)
    g.add_argument("--streamed-span-jitter", type=float, default=0.0)
    g.add_argument("--streamed-align", choices=("random", "shard"), default="random")
    g.add_argument("--streamed-mode", choices=("entire", "partial"), default="entire",
                   help="'entire' = zero-copy stream keeping the sender's bounds; "
                        "'partial' = deserialise-and-rewrite, split at the receiver's "
                        "flush-time shard boundaries")
    g.add_argument("--streamed-repair-state", choices=REPAIR_STATES, default="unrepaired")
    g.add_argument("--streamed-repair-sessions", type=int, default=1)
    g.add_argument("--no-coverage-metadata", action="store_true")
    g.add_argument("--flush-count", type=int, default=0)
    g.add_argument("--flush-size-bytes", default="128MiB")
    g.add_argument("--flush-repair-state", choices=REPAIR_STATES, default="unrepaired")
    g.add_argument("--data-directories", type=int, default=1)
    g.set_defaults(func=cmd_gen)

    a = sub.add_parser("analyze", help="show the level/overlap structure UCS sees")
    add_common(a)
    a.add_argument("input")
    a.add_argument("--show-sstables", type=int, default=0)
    a.set_defaults(func=cmd_analyze)

    s = sub.add_parser("simulate", help="run compactions and report what changes")
    add_common(s)
    s.add_argument("input")
    s.add_argument("-o", "--output")
    s.add_argument("--series")
    s.add_argument("--compaction-log", metavar="FILE",
                   help="CSV of every completed compaction: when it started and "
                        "finished, how long it ran, and how much it read")
    s.add_argument("--max-compactions", type=int, default=100000)
    s.add_argument("--merge-yield", type=float, default=1.0)
    s.add_argument("--trace", action="store_true")
    s.add_argument("--ticks", type=int, default=0,
                   help="run a steady-state workload for N ticks instead of to quiescence")
    s.add_argument("--tick-seconds", type=float, default=60.0)
    s.add_argument("--compaction-throughput", type=float, default=0,
                   help="MiB/s shared budget (0 = unlimited)")
    s.add_argument("--concurrent-compactors", type=int, default=2)
    s.add_argument("--data-directories", type=int, default=1)
    add_workload_args(s)
    s.set_defaults(func=cmd_simulate)

    v = sub.add_parser("serve", help="explore a run in the browser")
    add_common(v)
    v.add_argument("input", help="sstables JSON")
    v.add_argument("--port", type=int, default=8765)
    v.add_argument("--host", default="127.0.0.1")
    v.add_argument("--no-browser", action="store_true", help="do not open a browser")
    v.add_argument("--title", help="label shown in the viewer header")
    v.add_argument("--recording", metavar="FILE", help="also save the recording as JSON")
    v.add_argument("--drain", action="store_true",
                   help="record one frame per compaction while draining to quiescence")
    v.add_argument("--ticks", type=int, default=0,
                   help="record a steady-state workload of N ticks instead")
    v.add_argument("--tick-seconds", type=float, default=60.0)
    v.add_argument("--compaction-throughput", type=float, default=0,
                   help="MiB/s shared budget (0 = unlimited)")
    v.add_argument("--concurrent-compactors", type=int, default=2)
    v.add_argument("--data-directories", type=int, default=1)
    v.add_argument("--max-compactions", type=int, default=100000)
    v.add_argument("--merge-yield", type=float, default=1.0)
    add_workload_args(v)
    v.set_defaults(func=cmd_serve)

    w = sub.add_parser("sweep", help="compare parameter variations on the same input")
    add_common(w)
    w.add_argument("input")
    w.add_argument("--vary", action="append", default=[], metavar="OPT=v1;v2")
    w.add_argument("--csv")
    w.add_argument("--max-compactions", type=int, default=100000)
    w.add_argument("--merge-yield", type=float, default=1.0)
    w.set_defaults(func=cmd_sweep)

    args = ap.parse_args(argv)
    return args.func(args)
