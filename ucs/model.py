"""The simulated SSTable, Murmur3 token constants, and compaction grouping."""

from dataclasses import dataclass, field

# Murmur3Partitioner token space.  Internally we work on the half-open integer
# line [MIN_TOKEN, RING_END) so no range ever wraps -- ShardManagerNoDisks
# asserts the same.  RING_END is a sentinel, NOT a valid token: the largest
# real Murmur3 token is MAX_TOKEN, so anything stored as an inclusive `last`
# must be clamped with clamp_token().
MIN_TOKEN = -(2 ** 63)
MAX_TOKEN = 2 ** 63 - 1
RING_END = 2 ** 63
RING_SIZE = float(2 ** 64)

# ShardManager.MINIMUM_TOKEN_COVERAGE
MINIMUM_TOKEN_COVERAGE = 2.0 ** -48


def clamp_token(t):
    """Clamp an exclusive boundary to a valid inclusive Murmur3 token."""
    if t > MAX_TOKEN:
        return MAX_TOKEN
    if t < MIN_TOKEN:
        return MIN_TOKEN
    return t


@dataclass(eq=False)   # eq=False -> identity semantics, matching Java SSTableReader
class SSTable:
    """One simulated SSTable.

    `token_space_coverage` mirrors the StatsMetadata field: when > 0 UCS trusts
    it instead of recomputing the span from the key bounds (ShardManager.
    rangeSpanned).  Set it to 0.0 to force derivation from first/last.

    The repair fields drive compaction-group isolation.  Cassandra does *not*
    hand every SSTable of a table to one UCS instance: CompactionStrategyManager
    routes them to separate strategies by repair status and data directory, and
    pending-repair SSTables are further split by session.  Two SSTables in
    different groups can never be compacted together no matter what the
    scaling parameters say.
    """
    name: str
    first: int
    last: int
    on_disk_length: int
    token_space_coverage: float = 0.0
    max_timestamp: int = 0
    min_timestamp: int = 0
    origin: str = "unknown"          # flushed | streamed | compacted | generated
    generation: int = 0
    # -- compaction group identity (CompactionStrategyManager) --
    repaired_at: int = 0             # 0 == unrepaired
    pending_repair: str = None       # repair session id, or None
    transient_repair: bool = False
    data_directory: int = 0
    tags: dict = field(default_factory=dict)

    @property
    def covering_end(self):
        """Exclusive end of the covering range: Range(first, last.nextValidToken())."""
        return self.last + 1

    @property
    def span_tokens(self):
        return self.covering_end - self.first

    def compaction_group(self):
        """The CompactionStrategyManager holder + directory this SSTable routes to.

        Mirrors the routing described in CompactionStrategyManager's javadoc:
        transient-repair, pending-repair, repaired and unrepaired holders, each
        split by data directory, with the pending holders also split by session.
        """
        if self.pending_repair is not None:
            kind = "transient" if self.transient_repair else "pending"
            return (kind, self.pending_repair, self.data_directory)
        if self.repaired_at > 0:
            return ("repaired", None, self.data_directory)
        return ("unrepaired", None, self.data_directory)

    def to_json(self):
        d = {
            "name": self.name,
            "first_token": self.first,
            "last_token": self.last,
            "on_disk_length": self.on_disk_length,
            "token_space_coverage": self.token_space_coverage,
            "min_timestamp": self.min_timestamp,
            "max_timestamp": self.max_timestamp,
            "origin": self.origin,
            "generation": self.generation,
            "repaired_at": self.repaired_at,
            "pending_repair": self.pending_repair,
            "transient_repair": self.transient_repair,
            "data_directory": self.data_directory,
        }
        if self.tags:
            d["tags"] = dict(self.tags)
        return d

    @classmethod
    def from_json(cls, d):
        return cls(
            name=d["name"],
            first=int(d["first_token"]),
            last=int(d["last_token"]),
            on_disk_length=int(d["on_disk_length"]),
            token_space_coverage=float(d.get("token_space_coverage", 0.0) or 0.0),
            max_timestamp=int(d.get("max_timestamp", 0)),
            min_timestamp=int(d.get("min_timestamp", 0)),
            origin=d.get("origin", "unknown"),
            generation=int(d.get("generation", 0)),
            repaired_at=int(d.get("repaired_at", 0) or 0),
            pending_repair=d.get("pending_repair") or None,
            transient_repair=bool(d.get("transient_repair", False)),
            data_directory=int(d.get("data_directory", 0) or 0),
            tags=dict(d.get("tags", {})),
        )

    def __repr__(self):
        return "SSTable(%s, %d bytes, [%d, %d])" % (
            self.name, self.on_disk_length, self.first, self.last)


def group_sstables(sstables):
    """Split SSTables into the compaction groups Cassandra would isolate them into.

    Returns an ordered dict of group key -> list.  UCS must be run separately
    for each: overlap, thresholds and picks are all per-group.
    """
    groups = {}
    for s in sstables:
        groups.setdefault(s.compaction_group(), []).append(s)
    return dict(sorted(groups.items(), key=lambda kv: (str(kv[0][0]), str(kv[0][1]), kv[0][2])))


def describe_group(key):
    kind, session, directory = key
    parts = [kind]
    if session:
        parts.append("session=%s" % session)
    parts.append("dir=%d" % directory)
    return " ".join(parts)
