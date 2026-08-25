"""Port of org.apache.cassandra.utils.Overlaps (Cassandra 5.0).

Faithful to the Java: same algorithm, same ordering assumptions.  The only
change is that Python sets are used where Java used HashSet, which is
equivalent because SSTable uses identity equality.
"""

import heapq
from enum import Enum


class InclusionMethod(Enum):
    NONE = "NONE"
    SINGLE = "SINGLE"
    TRANSITIVE = "TRANSITIVE"


def construct_overlap_sets(items, starts_after, starts_key, ends_key):
    """Overlaps.constructOverlapSets.

    Returns a minimal ordered list of overlap sets: non-overlapping items never
    share a set, no item appears in non-consecutive sets, and every point where
    items overlap is covered by some set listing all of them.

    `starts_after(a, b)` must report whether a's start is fully after b's end.
    """
    overlaps = []
    if not items:
        return overlaps

    items = sorted(items, key=starts_key)
    active = []           # heap ordered by ends_key -- the Java PriorityQueue
    counter = 0
    for item in items:
        if active and starts_after(item, active[0][2]):
            # New item starts after some active ends: emit the current active set...
            overlaps.append({entry[2] for entry in active})
            # ...then drop everything else that also ends before this start.
            while active and starts_after(item, active[0][2]):
                heapq.heappop(active)
        heapq.heappush(active, (ends_key(item), counter, item))
        counter += 1

    assert active
    overlaps.append({entry[2] for entry in active})
    return overlaps


def assign_overlaps_into_buckets(threshold, inclusion_method, overlaps, bucket_maker):
    """Overlaps.assignOverlapsIntoBuckets.

    `bucket_maker(overlaps, start_index_inclusive, end_index_exclusive)` builds
    the bucket object.
    """
    buckets = []
    region_count = len(overlaps)
    last_end = -1
    i = 0
    while i < region_count:
        bucket = overlaps[i]
        max_overlap = len(bucket)
        if max_overlap < threshold:
            i += 1
            continue

        start_index = i
        end_index = i + 1

        if inclusion_method is not InclusionMethod.NONE:
            all_overlapping = set(bucket)
            # TRANSITIVE keeps growing the target set; SINGLE compares against
            # the originally selected set only.
            transitive = inclusion_method is InclusionMethod.TRANSITIVE
            overlap_target = all_overlapping if transitive else bucket

            j = i - 1
            while j > last_end:
                nxt = overlaps[j]
                if not (nxt & overlap_target):
                    break
                all_overlapping |= nxt
                j -= 1
            start_index = j + 1

            j = i + 1
            while j < region_count:
                nxt = overlaps[j]
                if not (nxt & overlap_target):
                    break
                all_overlapping |= nxt
                j += 1
            i = j - 1
            end_index = j

        buckets.append(bucket_maker(overlaps, start_index, end_index))
        last_end = i
        i += 1
    return buckets


def pull_last(source, limit):
    """Overlaps.pullLast -- removes the last `limit` entries from `source`."""
    result = []
    while limit > 0:
        result.append(source.pop())
        limit -= 1
    return result


def pull_last_with_overlap_limit(all_objects_sorted, overlap_sets, limit):
    """Overlaps.pullLastWithOverlapLimit."""
    sets_count = len(overlap_sets)
    selected_in_bucket = [0] * sets_count
    all_count = len(all_objects_sorted)
    for selected_count in range(all_count):
        candidate = all_objects_sorted[all_count - 1 - selected_count]
        for i in range(sets_count):
            if candidate in overlap_sets[i]:
                selected_in_bucket[i] += 1
                if selected_in_bucket[i] > limit:
                    return pull_last(all_objects_sorted, selected_count)
    return all_objects_sorted
