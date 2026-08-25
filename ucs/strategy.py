"""Port of org.apache.cassandra.db.compaction.UnifiedCompactionStrategy (Cassandra 5.0).

Covers the selection half of UCS: forming levels by density, splitting each
level into overlap buckets, and choosing the compaction pick.  Expiration
(maybeGetExpiredSSTables) is not modelled -- see simulate.py for why.
"""

import random

from .controller import MAX_LEVELS, Controller, print_scaling_parameter
from .overlaps import (assign_overlaps_into_buckets, construct_overlap_sets,
                       pull_last, pull_last_with_overlap_limit)
from .units import pretty_bytes


def starts_after(a, b):
    """UnifiedCompactionStrategy.startsAfter -- strict, because spans are end-inclusive."""
    return a.first > b.last


def _starts_key(s):
    return (s.first, s.name)


def _ends_key(s):
    return (s.last, s.name)


def _max_timestamp_descending(s):
    # SSTableReader.maxTimestampDescending -- oldest ends up at the back, which
    # is where constructPick pulls from.
    return (-s.max_timestamp, s.name)


class CompactionPick(list):
    def __init__(self, level, overlap, sstables):
        super().__init__(sstables)
        self.level = level
        self.overlap = overlap

    def __repr__(self):
        return "CompactionPick(level=%d, overlap=%d, n=%d)" % (
            self.level, self.overlap, len(self))


class SelectionContext:
    def __init__(self, controller):
        self.controller = controller
        self.estimated_remaining_tasks = 0


class Bucket:
    """UnifiedCompactionStrategy.Bucket."""

    def __init__(self, level, all_sstables, max_overlap, overlap_sets=None):
        self.level = level
        self.all_sstables_sorted = sorted(all_sstables, key=_max_timestamp_descending)
        self.max_overlap = max_overlap
        self.overlap_sets = overlap_sets

    def construct_pick(self, controller):
        """Bucket.constructPick."""
        count = self.max_overlap
        threshold = self.level.threshold
        fanout = self.level.fanout
        index = self.level.index
        max_sstables_to_compact = max(fanout, controller.max_sstables_to_compact())

        assert count >= threshold

        if count <= fanout:
            # Happy path: compact the whole bucket, uncapped.
            return CompactionPick(index, count, self.all_sstables_sorted)

        if count <= fanout * controller.get_fanout(index + 1) or max_sstables_to_compact == fanout:
            # A bit late, but not enough to jump levels: cap at maxSSTablesToCompact.
            if count <= max_sstables_to_compact:
                return CompactionPick(index, count, self.all_sstables_sorted)
            return CompactionPick(index, max_sstables_to_compact,
                                  self.pull_oldest_sstables(max_sstables_to_compact))

        # Very late: pick a size that lays the data out the way a caught-up
        # compaction hierarchy would.
        pick_size = self._select_pick_size(controller, max_sstables_to_compact)
        return CompactionPick(index, pick_size, self.pull_oldest_sstables(pick_size))

    def _select_pick_size(self, controller, max_sstables_to_compact):
        """Bucket.selectPickSize."""
        fanout = self.level.fanout
        next_step = fanout
        index = self.level.index
        limit = min(max_sstables_to_compact, self.max_overlap)
        while True:
            pick_size = next_step
            index += 1
            fanout = controller.get_fanout(index)
            next_step *= fanout
            if next_step > limit:
                break

        if self.level.scaling_parameter < 0:
            # Levelled: compact everything that would reach this level.
            pick_size *= limit // pick_size
            assert pick_size > 0
        return pick_size

    def pull_oldest_sstables(self, overlap_limit):
        raise NotImplementedError


class SimpleBucket(Bucket):
    def __init__(self, level, sstables):
        super().__init__(level, sstables, len(sstables))

    def pull_oldest_sstables(self, overlap_limit):
        if len(self.all_sstables_sorted) <= overlap_limit:
            return self.all_sstables_sorted
        return pull_last(list(self.all_sstables_sorted), overlap_limit)


class MultiSetBucket(Bucket):
    def __init__(self, level, overlap_sets):
        all_ = set()
        max_overlap = 0
        for section in overlap_sets:
            max_overlap = max(max_overlap, len(section))
            all_ |= section
        super().__init__(level, all_, max_overlap, overlap_sets)

    def pull_oldest_sstables(self, overlap_limit):
        return pull_last_with_overlap_limit(
            list(self.all_sstables_sorted), self.overlap_sets, overlap_limit)


class Level:
    """UnifiedCompactionStrategy.Level."""

    def __init__(self, controller, index, min_density, max_density):
        self.index = index
        self.survival_factor = controller.get_survival_factor(index)
        self.scaling_parameter = controller.get_scaling_parameter(index)
        self.fanout = controller.get_fanout(index)
        self.threshold = controller.get_threshold(index)
        self.sstables = []
        self.min = min_density
        self.max = max_density
        self.max_overlap = -1
        self._buckets = None

    def add(self, sstable):
        self.sstables.append(sstable)

    def get_buckets(self, context):
        """Level.getBuckets.  Sets max_overlap even when returning None."""
        overlaps = construct_overlap_sets(self.sstables, starts_after, _starts_key, _ends_key)
        for overlap in overlaps:
            self.max_overlap = max(self.max_overlap, len(overlap))
        if self.max_overlap < self.threshold:
            return None

        def make_bucket(ovl, start_index, end_index):
            if end_index == start_index + 1:
                return SimpleBucket(self, ovl[start_index])
            return MultiSetBucket(self, ovl[start_index:end_index])

        return assign_overlaps_into_buckets(
            self.threshold, context.controller.overlap_inclusion_method,
            overlaps, make_bucket)

    def get_compaction_pick(self, context, rng):
        """Level.getCompactionPick."""
        buckets = self.get_buckets(context)
        self._buckets = buckets
        if buckets is None:
            return None

        estimated_remaining_tasks = 0
        overlap_matching_count = 0
        selected_bucket = None
        controller = context.controller
        for bucket in buckets:
            # Reservoir sampling of size 1 over the buckets with the highest overlap.
            if bucket.max_overlap == self.max_overlap:
                overlap_matching_count += 1
                if rng.randrange(overlap_matching_count) == 0:
                    selected_bucket = bucket
            estimated_remaining_tasks += bucket.max_overlap // self.threshold
        context.estimated_remaining_tasks += estimated_remaining_tasks
        assert selected_bucket is not None
        return selected_bucket.construct_pick(controller)

    def describe(self):
        return "W: %d, T: %d, F: %d, index: %d, min: %s, max: %s, %d sstables, overlap %s" % (
            self.scaling_parameter, self.threshold, self.fanout, self.index,
            pretty_bytes(self.min), pretty_bytes(self.max),
            len(self.sstables), self.max_overlap)


class UnifiedCompactionStrategy:
    """The selection logic of UCS, over a plain list of SSTables."""

    def __init__(self, controller=None, shard_manager=None, seed=0):
        from .shards import ShardManager
        self.controller = controller or Controller()
        self.shard_manager = shard_manager or ShardManager()
        self.rng = random.Random(seed)

    # -- levels -------------------------------------------------------------
    def form_levels(self, sstables):
        """UnifiedCompactionStrategy.formLevels."""
        controller = self.controller
        sm = self.shard_manager
        suitable = sorted(sstables, key=lambda s: (sm.density(s), s.name))

        levels = []
        max_density = controller.get_max_level_density(
            0, controller.get_base_sstable_size(controller.get_fanout(0))
            / sm.local_space_coverage())
        index = 0
        level = Level(controller, index, 0, max_density)
        for candidate in suitable:
            density = sm.density(candidate)
            if density < level.max:
                level.add(candidate)
                continue

            levels.append(level)   # add even if empty
            while True:
                index += 1
                min_density = max_density
                max_density = controller.get_max_level_density(index, min_density)
                level = Level(controller, index, min_density, max_density)
                if density < level.max:
                    level.add(candidate)
                    break
                levels.append(level)   # add the empty level
                if index > MAX_LEVELS * 4:
                    raise RuntimeError("level explosion -- density %r never bounded" % density)

        if level.sstables:
            levels.append(level)
        return levels

    def get_levels(self, sstables):
        return self.form_levels(sstables)

    # -- selection ----------------------------------------------------------
    def get_next_compaction_pick(self, sstables, compacting=()):
        """UnifiedCompactionStrategy.getNextCompactionPick.

        Returns (pick_or_None, estimated_remaining_tasks, levels).
        """
        compacting = set(compacting)
        suitable = [s for s in sstables if s not in compacting]
        context = SelectionContext(self.controller)

        # chooseCompactionPick: highest overlap wins; ties prefer the lower level.
        max_overlap = -1
        selected = None
        levels = self.form_levels(suitable)
        for level in levels:
            pick = level.get_compaction_pick(context, self.rng)
            if level.max_overlap > max_overlap:
                max_overlap = level.max_overlap
                selected = pick
        return selected, context.estimated_remaining_tasks, levels
