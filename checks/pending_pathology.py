#!/usr/bin/env python3
"""UCS can report pending compactions while selecting none.

chooseCompactionPick keeps the pick from whichever level has the highest
maxOverlap.  A level below its *own* threshold still sets maxOverlap but yields
a null pick, so it can displace a valid pick from another level.  The pending
estimate, however, only counts levels that are at or above threshold -- so the
two disagree, and UCS sits idle with work reported outstanding.

Faithful to org.apache.cassandra.db.compaction.UnifiedCompactionStrategy
(cassandra-5.0), chooseCompactionPick + Level.getCompactionPick.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ucs.controller import Controller, UCSOptions
from ucs.model import MIN_TOKEN, MAX_TOKEN, SSTable
from ucs.shards import ShardManager
from ucs.strategy import UnifiedCompactionStrategy


def main():
    sm = ShardManager()
    # 'T4, N': level 0 needs 4 overlapping files, every level above needs 2.
    controller = Controller(UCSOptions(scaling_parameters="T4, N"),
                            flush_size_bytes=128 << 20)
    strategy = UnifiedCompactionStrategy(controller, sm)

    def full(name, size, ts):
        return SSTable(name, MIN_TOKEN, MAX_TOKEN, size, 1.0, max_timestamp=ts)

    high = [full("H%d" % i, 4 << 30, 10 + i) for i in range(2)]   # level 4, overlap 2, T=2
    low = [full("L%d" % i, 100 << 20, i) for i in range(3)]       # level 0, overlap 3, T=4

    for label, sstables in (("level 4 alone", high),
                            ("plus 3 files in level 0", low + high)):
        pick, pending, levels = strategy.get_next_compaction_pick(sstables)
        shape = [(l.index, l.max_overlap, l.threshold) for l in levels if l.sstables]
        print("  %-24s levels(idx,overlap,T)=%-26s pick=%-6s pending=%d"
              % (label, shape, "yes" if pick else "NONE", pending))


if __name__ == "__main__":
    main()
