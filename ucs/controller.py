"""Port of org.apache.cassandra.db.compaction.unified.Controller (Cassandra 5.0).

Every table option UCS accepts is exposed on UCSOptions, plus `survival_factors`
which is hard-wired to 1 in Cassandra but is a real knob in the design doc, so
the simulator lets you vary it.
"""

import math
import re
from dataclasses import dataclass, field

from .overlaps import InclusionMethod
from .units import parse_human_bytes, parse_percent

INVERSE_SQRT_2 = math.sqrt(0.5)
INVERSE_LOG_2 = 1.0 / math.log(2)
MAX_SHARD_SHIFT = 20
MAX_SHARD_SPLIT = float(1 << MAX_SHARD_SHIFT)
MIN_TARGET_SSTABLE_SIZE = 1 << 20
MAX_LEVELS = 32
JAVA_INT_MAX = 2 ** 31 - 1

_SCALING_PARAMETER = re.compile(r"^(?:(N)|L([0-9]+)|T([0-9]+)|([+-]?[0-9]+))$")


class ConfigurationError(ValueError):
    pass


# ---------------------------------------------------------------- helpers ---

def _java_int(d):
    """Java's (int) cast of a double: truncate toward zero, saturating."""
    if d != d:            # NaN -> 0
        return 0
    if d >= JAVA_INT_MAX:
        return JAVA_INT_MAX
    if d <= -JAVA_INT_MAX - 1:
        return -JAVA_INT_MAX - 1
    return int(d)


def _highest_one_bit(x):
    """Integer.highestOneBit."""
    return 0 if x <= 0 else 1 << (x.bit_length() - 1)


def fanout_from_scaling_parameter(w):
    """UnifiedCompactionStrategy.fanoutFromScalingParameter."""
    return 2 - w if w < 0 else 2 + w


def threshold_from_scaling_parameter(w):
    """UnifiedCompactionStrategy.thresholdFromScalingParameter."""
    return 2 if w <= 0 else 2 + w


def parse_scaling_parameter(value):
    """UnifiedCompactionStrategy.parseScalingParameter: 'N'|'L<n>'|'T<n>'|<int> -> W."""
    m = _SCALING_PARAMETER.match(value.strip())
    if not m:
        raise ConfigurationError(
            "Scaling parameter %s must match N|L[0-9]+|T[0-9]+|[+-]?[0-9]+" % value)
    if m.group(1):
        return 0
    if m.group(2):
        return 2 - _at_least_2(int(m.group(2)), value)
    if m.group(3):
        return _at_least_2(int(m.group(3)), value) - 2
    return int(m.group(4))


def _at_least_2(value, s):
    if value < 2:
        raise ConfigurationError("Fan factor cannot be lower than 2 in %s" % s)
    return value


def print_scaling_parameter(w):
    """UnifiedCompactionStrategy.printScalingParameter."""
    if w < 0:
        return "L%d" % (2 - w)
    if w > 0:
        return "T%d" % (w + 2)
    return "N"


def parse_scaling_parameters(s):
    return [parse_scaling_parameter(part) for part in s.split(",")]


def print_scaling_parameters(ws):
    return ", ".join(print_scaling_parameter(w) for w in ws)


# ---------------------------------------------------------------- options ---

@dataclass
class UCSOptions:
    """The full set of UCS table options (Cassandra 5.0 defaults)."""
    scaling_parameters: str = "T4"
    target_sstable_size: str = "1GiB"
    min_sstable_size: str = "100MiB"
    base_shard_count: int = 4
    sstable_growth: str = "0.333"
    # Cassandra's default is "0", which the Controller turns into unlimited.
    # (The Javadoc claiming 32 is stale -- see Controller.fromOptions.)
    max_sstables_to_compact: int = 0
    # None means "not supplied".  Cassandra rejects an explicit override below
    # 1MiB, so an explicit "0MiB" is invalid even though absence means zero.
    flush_size_override: str = None
    expired_sstable_check_frequency_seconds: int = 600
    unsafe_aggressive_sstable_expiration: bool = False
    overlap_inclusion_method: str = "TRANSITIVE"
    # Not a Cassandra table option (fixed at 1.0 there); exposed for experiments.
    survival_factors: tuple = (1.0,)

    #: Names accepted by ``--set``/sweeps.
    TABLE_OPTIONS = (
        "scaling_parameters", "target_sstable_size", "min_sstable_size",
        "base_shard_count", "sstable_growth", "max_sstables_to_compact",
        "flush_size_override", "expired_sstable_check_frequency_seconds",
        "unsafe_aggressive_sstable_expiration", "overlap_inclusion_method",
        "survival_factors",
    )

    @classmethod
    def from_dict(cls, d):
        unknown = set(d) - set(cls.TABLE_OPTIONS) - {"class"}
        if unknown:
            raise ConfigurationError("unknown UCS option(s): %s" % ", ".join(sorted(unknown)))
        kwargs = {k: v for k, v in d.items() if k in cls.TABLE_OPTIONS}
        if kwargs.get("flush_size_override") in ("", None):
            kwargs.pop("flush_size_override", None)
        if "survival_factors" in kwargs and isinstance(kwargs["survival_factors"], str):
            kwargs["survival_factors"] = tuple(
                float(x) for x in kwargs["survival_factors"].split(","))
        if "unsafe_aggressive_sstable_expiration" in kwargs:
            v = kwargs["unsafe_aggressive_sstable_expiration"]
            if not isinstance(v, bool):
                # Controller.validateOptions rejects anything but true/false.
                if str(v).lower() not in ("true", "false"):
                    raise ConfigurationError(
                        "unsafe_aggressive_sstable_expiration should either be "
                        "'true' or 'false', not %s" % v)
                v = str(v).lower() == "true"
            kwargs["unsafe_aggressive_sstable_expiration"] = v
        for int_opt in ("base_shard_count", "max_sstables_to_compact",
                        "expired_sstable_check_frequency_seconds"):
            if int_opt in kwargs:
                try:
                    kwargs[int_opt] = int(kwargs[int_opt])
                except (TypeError, ValueError):
                    raise ConfigurationError("%s is not a parsable int (base10) for %s"
                                             % (kwargs[int_opt], int_opt))
        return cls(**kwargs)

    def as_dict(self):
        """The complete option set, for round-tripping through a state file.

        `as_cql` deliberately shows only the options that belong in an ALTER;
        persistence must not drop the rest, or reloading silently reverts them
        to defaults (overlap_inclusion_method in particular changes picks).
        """
        d = {}
        for k in self.TABLE_OPTIONS:
            v = getattr(self, k)
            if v is None:
                continue
            if k == "survival_factors":
                v = ",".join(str(x) for x in v)
            elif isinstance(v, bool):
                v = "true" if v else "false"
            d[k] = str(v)
        return d

    def as_cql(self):
        """The subset that forms a real CQL compaction map."""
        d = {"class": "org.apache.cassandra.db.compaction.UnifiedCompactionStrategy",
             "scaling_parameters": self.scaling_parameters,
             "target_sstable_size": self.target_sstable_size,
             "min_sstable_size": self.min_sstable_size,
             "base_shard_count": str(self.base_shard_count),
             "sstable_growth": self.sstable_growth,
             "max_sstables_to_compact": str(self.max_sstables_to_compact),
             "overlap_inclusion_method": self.overlap_inclusion_method,
             "expired_sstable_check_frequency_seconds":
                 str(self.expired_sstable_check_frequency_seconds)}
        if self.flush_size_override is not None:
            d["flush_size_override"] = self.flush_size_override
        return d


# ------------------------------------------------------------- controller ---

class Controller:
    """Controller.fromOptions + the numeric methods UCS relies on."""

    def __init__(self, options=None, flush_size_bytes=None):
        opts = options or UCSOptions()
        self.options = opts
        self.scaling_parameters = parse_scaling_parameters(opts.scaling_parameters)
        self.survival_factors = list(opts.survival_factors) or [1.0]
        self.base_shard_count = int(opts.base_shard_count)
        self.target_sstable_size = float(parse_human_bytes(opts.target_sstable_size))
        self.min_sstable_size = parse_human_bytes(opts.min_sstable_size)
        self.sstable_growth = parse_percent(opts.sstable_growth)
        self.flush_size_override_supplied = opts.flush_size_override is not None
        self.flush_size_override = (parse_human_bytes(opts.flush_size_override)
                                    if self.flush_size_override_supplied else 0)
        try:
            self.overlap_inclusion_method = InclusionMethod[
                opts.overlap_inclusion_method.upper()]
        except KeyError:
            raise ConfigurationError(
                "Invalid overlap inclusion method %s. The valid options are %s."
                % (opts.overlap_inclusion_method, [m.name for m in InclusionMethod]))
        # Controller ctor: "if (maxSSTablesToCompact <= 0) maxSSTablesToCompact = Integer.MAX_VALUE"
        m = int(opts.max_sstables_to_compact)
        self._max_sstables_to_compact = JAVA_INT_MAX if m <= 0 else m
        # Observed flush size (cfs.metric.flushSizeOnDisk).  Cassandra has no
        # fixed default here: before the table has flushed, the metric is
        # unknown and getBaseSstableSize falls back to a 1MiB floor; afterwards
        # it is the table's own measurement.  We therefore default to
        # "unknown" rather than inventing a value -- this figure sets the first
        # density boundary and hence every level boundary above it, so a made-up
        # default can shift the whole hierarchy by orders of magnitude.
        self.flush_size_known = flush_size_bytes is not None
        self._observed_flush_size = float(flush_size_bytes or 0.0)
        self.validate()

    # -- validation, mirroring Controller.validateOptions ------------------
    def validate(self):
        if self.base_shard_count <= 0:
            raise ConfigurationError("base_shard_count should be positive: %d"
                                     % self.base_shard_count)
        if self.target_sstable_size < MIN_TARGET_SSTABLE_SIZE:
            raise ConfigurationError("target_sstable_size must be at least 1MiB")
        if self.min_sstable_size < 0:
            raise ConfigurationError("min_sstable_size should be >= 0")
        limit = math.ceil(self.target_sstable_size * INVERSE_SQRT_2)
        if self.min_sstable_size >= limit:
            raise ConfigurationError(
                "min_sstable_size (%d) should be less than 70%% of target_sstable_size (%d)"
                % (self.min_sstable_size, int(self.target_sstable_size)))
        if not 0 <= self.sstable_growth <= 1:
            raise ConfigurationError("sstable_growth must be between 0 and 1")
        # Absence means zero internally, but an explicitly supplied override
        # below 1MiB is rejected -- so "0MiB" is not a valid table option.
        if self.flush_size_override_supplied and self.flush_size_override < MIN_TARGET_SSTABLE_SIZE:
            raise ConfigurationError(
                "flush_size_override %s is not acceptable, size must be at least 1MiB"
                % self.options.flush_size_override)
        if int(self.options.expired_sstable_check_frequency_seconds) <= 0:
            raise ConfigurationError(
                "expired_sstable_check_frequency_seconds should be positive: %s"
                % self.options.expired_sstable_check_frequency_seconds)

    # -- per-level parameters ---------------------------------------------
    def get_scaling_parameter(self, index):
        if index < 0:
            raise ValueError("Index should be >= 0: %d" % index)
        ps = self.scaling_parameters
        return ps[index] if index < len(ps) else ps[-1]

    def get_fanout(self, index):
        return fanout_from_scaling_parameter(self.get_scaling_parameter(index))

    def get_threshold(self, index):
        return threshold_from_scaling_parameter(self.get_scaling_parameter(index))

    def get_survival_factor(self, index):
        if index < 0:
            raise ValueError("Index should be >= 0: %d" % index)
        fs = self.survival_factors
        return fs[index] if index < len(fs) else fs[-1]

    def max_sstables_to_compact(self):
        return self._max_sstables_to_compact

    # -- sizes and densities ----------------------------------------------
    def get_flush_size_bytes(self):
        """Controller.getFlushSizeBytes (rounded up to whole MiB, as in Java)."""
        if self.flush_size_override > 0:
            return self.flush_size_override
        return int(math.ceil(self._observed_flush_size / (1 << 20))) << 20

    def observed_flush_size(self):
        """The raw cfs.metric.flushSizeOnDisk value, unrounded."""
        return self._observed_flush_size

    def flush_shard_count(self, shard_manager):
        """Shard count used when writing a flush or a partial stream.

        UnifiedCompactionStrategy.createSSTableMultiWriter uses the *raw*
        observed flush size scaled by shard coverage -- not getFlushSizeBytes(),
        which rounds to whole MiB and honours flush_size_override.
        """
        density = (self._observed_flush_size * shard_manager.shard_set_coverage()
                   / shard_manager.local_space_coverage())
        return self.get_num_shards(density)

    def get_base_sstable_size(self, f):
        """Controller.getBaseSstableSize."""
        return max(1 << 20, self.get_flush_size_bytes()) * (1.0 - 0.9 / f)

    def get_max_level_density(self, index, min_size):
        """Controller.getMaxLevelDensity."""
        return math.floor(min_size * self.get_fanout(index) * self.get_survival_factor(index))

    # -- sharding ----------------------------------------------------------
    def get_num_shards(self, local_density):
        """Controller.getNumShards.

        `local_density` must already be normalised to the span being split,
        i.e. density * shardSetCoverage.
        """
        if self.min_sstable_size > 0:
            count = local_density / self.min_sstable_size
            # "if (!(count >= baseShardCount))" -- also true for NaN
            if not (count >= self.base_shard_count):
                return min(_highest_one_bit(_java_int(count) | 1),
                           self.base_shard_count & -self.base_shard_count)

        if self.sstable_growth == 1:
            return self.base_shard_count

        if self.sstable_growth == 0:
            count = local_density / (self.target_sstable_size * INVERSE_SQRT_2
                                     * self.base_shard_count)
            if count > MAX_SHARD_SPLIT:
                count = MAX_SHARD_SPLIT
            assert not (count < 0)
            return self.base_shard_count * _highest_one_bit(_java_int(count) | 1)

        count = local_density / (self.target_sstable_size * self.base_shard_count)
        if count <= 0 or count != count:
            # Math.log(0) is -Infinity in Java and log(NaN) is NaN; both land in
            # the "pow < 0 / NaN" branch below.
            return self.base_shard_count
        count_log = math.log(count)
        pow_ = count_log * INVERSE_LOG_2 * (1 - self.sstable_growth) + 0.5
        if pow_ >= MAX_SHARD_SHIFT:
            return self.base_shard_count << MAX_SHARD_SHIFT
        if pow_ >= 0:
            return self.base_shard_count << int(pow_)
        return self.base_shard_count

    def __str__(self):
        return "Controller(Ws=%s, target=%s, min=%s, base_shards=%d, growth=%s)" % (
            print_scaling_parameters(self.scaling_parameters),
            self.options.target_sstable_size, self.options.min_sstable_size,
            self.base_shard_count, self.sstable_growth)
