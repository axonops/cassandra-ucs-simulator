"""Port of ShardManager / ShardManagerNoDisks / ShardTracker (Cassandra 5.0).

Only the no-disks variant is modelled: one shard set covering the node's local
ranges.  That is what a node with a single data directory uses, which is the
common case.  Multiple data directories (ShardManagerDiskAware) would split the
local ranges per directory first; simulate that by running one node per disk.
"""

from dataclasses import dataclass

from .model import (MIN_TOKEN, MINIMUM_TOKEN_COVERAGE, RING_END, RING_SIZE,
                    clamp_token)


@dataclass(frozen=True)
class WeightedRange:
    """A locally-owned token range, half-open as (left, right] in Cassandra."""
    left: int
    right: int
    weight: float = 1.0

    @property
    def size(self):
        """Fraction of the ring covered, weighted (Splitter.WeightedRange.size)."""
        return (self.right - self.left) / RING_SIZE * self.weight

    def intersection_size(self, left, right):
        lo = max(self.left, left)
        hi = min(self.right, right)
        if hi <= lo:
            return 0.0
        return (hi - lo) / RING_SIZE * self.weight


def whole_ring():
    """A single node owning the entire ring."""
    return [WeightedRange(MIN_TOKEN, RING_END, 1.0)]


def vnode_ranges(num_ranges, owned_fraction=1.0, seed=None):
    """`num_ranges` evenly spaced local ranges covering `owned_fraction` of the ring.

    This models a vnode node: the locally-owned space is a set of disjoint
    slices scattered around the ring rather than one contiguous span.
    """
    if num_ranges < 1:
        raise ValueError("num_ranges must be >= 1")
    if not 0 < owned_fraction <= 1.0:
        raise ValueError("owned_fraction must be in (0, 1]")
    slot = (RING_END - MIN_TOKEN) // num_ranges
    width = int(slot * owned_fraction)
    ranges = []
    for i in range(num_ranges):
        left = MIN_TOKEN + i * slot
        ranges.append(WeightedRange(left, left + width, 1.0))
    return ranges


class ShardManager:
    """ShardManagerNoDisks."""

    def __init__(self, local_ranges=None):
        self.local_ranges = list(local_ranges or whole_ring())
        # ShardManagerNoDisks.localRangePositions: cumulative weighted coverage.
        self.local_range_positions = []
        position = 0.0
        for r in self.local_ranges:
            position += r.size
            self.local_range_positions.append(position)

    # -- coverage ----------------------------------------------------------
    def local_space_coverage(self):
        return self.local_range_positions[-1]

    def shard_set_coverage(self):
        return self.local_space_coverage()

    def range_spanned_tokens(self, left, right):
        """ShardManagerNoDisks.rangeSizeNonWrapping over the half-open (left, right]."""
        total = 0.0
        for r in self.local_ranges:
            total += r.intersection_size(left, right)
        return total

    def range_spanned_bounds(self, first, last):
        """rangeSpanned(first, last) -- coveringRange increments `last`."""
        return self.range_spanned_tokens(first, last + 1)

    def range_spanned(self, sstable):
        """ShardManager.rangeSpanned(SSTableReader).

        Trusts the stored token_space_coverage when positive, exactly as
        Cassandra trusts the StatsMetadata field; falls back to the key bounds
        otherwise.  Spans below MINIMUM_TOKEN_COVERAGE are replaced with 1.0.
        """
        reported = sstable.token_space_coverage
        if reported > 0:
            span = reported
        else:
            span = self.range_spanned_bounds(sstable.first, sstable.last)
        if span >= MINIMUM_TOKEN_COVERAGE:
            return span
        return 1.0

    # -- density -----------------------------------------------------------
    def density(self, sstable):
        """ShardManager.density: on-disk size divided by covered token share."""
        return sstable.on_disk_length / self.range_spanned(sstable)

    def calculate_combined_density(self, sstables):
        """ShardManager.calculateCombinedDensity."""
        if not sstables:
            return 0.0
        on_disk = 0
        lo = None
        hi = None
        for s in sstables:
            on_disk += s.on_disk_length
            lo = s.first if lo is None or s.first < lo else lo
            hi = s.last if hi is None or s.last > hi else hi
        span = self.range_spanned_bounds(lo, hi)
        if span >= MINIMUM_TOKEN_COVERAGE:
            return on_disk / span
        return float(on_disk)

    # -- boundaries --------------------------------------------------------
    def position_to_token(self, to_pos):
        """BoundaryTracker.getEndToken: map accumulated coverage back to a token."""
        idx = 0
        left = 0.0
        right = self.local_range_positions[0]
        while to_pos > right and idx + 1 < len(self.local_range_positions):
            idx += 1
            left = right
            right = self.local_range_positions[idx]
        r = self.local_ranges[idx]
        denom = (right - left)
        ratio = 0.0 if denom <= 0 else (to_pos - left) / denom
        ratio = min(max(ratio, 0.0), 1.0)
        return int(r.left + round((r.right - r.left) * ratio))

    def shard_bounds(self, edges, i):
        """Inclusive (first, last) token pair for shard `i` of an edge list.

        The final edge is the exclusive RING_END sentinel, so the last shard's
        inclusive bound is clamped to MAX_TOKEN -- otherwise generated metadata
        would carry 2^63, which is not a valid Murmur3 token.
        """
        first = edges[i] if i == 0 else edges[i] + 1
        return clamp_token(first), clamp_token(edges[i + 1])

    def boundaries(self, shard_count):
        """ShardManager.boundaries(count) as an explicit list of edge tokens.

        Returns `shard_count + 1` tokens; shard i covers (edges[i], edges[i+1]],
        matching BoundaryTracker's shardStart/shardEnd walk.  The final entry is
        the exclusive end of the local ranges (RING_END for a whole-ring node),
        so use shard_bounds() to get storable inclusive tokens.
        """
        if shard_count < 1:
            shard_count = 1
        range_step = self.local_space_coverage() / shard_count
        edges = [self.local_ranges[0].left]
        for i in range(1, shard_count):
            edges.append(self.position_to_token(range_step * i))
        edges.append(self.local_ranges[-1].right)
        # Guard against duplicate edges from rounding on tiny shards.
        for i in range(1, len(edges)):
            if edges[i] < edges[i - 1]:
                edges[i] = edges[i - 1]
        return edges

    def shard_index_of(self, token, edges):
        """Index of the shard containing `token` for the given edge list."""
        lo, hi = 0, len(edges) - 2
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if token > edges[mid]:
                lo = mid
            else:
                hi = mid - 1
        return max(0, min(lo, len(edges) - 2))
