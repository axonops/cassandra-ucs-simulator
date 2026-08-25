"""Size/percent parsing ported from org.apache.cassandra.utils.FBUtilities.

This matches Cassandra exactly, including the parts that surprise people:

* the value must end in ``B`` -- ``512`` and ``8Gi`` are rejected;
* prefixes are case-sensitive and taken from ``qryzafpnum KMGTPEZYRQ``, so
  ``100mB`` is 100 milli-bytes, not 100 mebibytes;
* an ``i`` after the prefix means binary, its absence means **decimal** --
  ``1GB`` is 1,000,000,000 bytes while ``1GiB`` is 1,073,741,824;
* ``*2^N`` binary exponents are accepted, as in ``1*2^30B``.

Matching matters because operators paste real CQL compaction options in here,
and a silent 7% difference on ``target_sstable_size`` moves shard counts.
"""

import math
import re

# FBUtilities.UNIT_PREFIXES / UNIT_PREFIXES_BASE
UNIT_PREFIXES = "qryzafpnum KMGTPEZYRQ"
UNIT_PREFIXES_BASE = UNIT_PREFIXES.index(" ")
BASE_NUMBER_PATTERN = re.compile(r"NaN|[+-]?Infinity|[+-]?\d+(\.\d+)?([eE]([+-]?)\d+)?")
BINARY_EXPONENT = re.compile(r"\*2\^([+-]?\d+)")


def parse_human_readable(datum, separator=None, unit="B"):
    """FBUtilities.parseHumanReadable."""
    datum = str(datum)
    end = len(datum)
    if unit is not None:
        if not datum.endswith(unit):
            raise ValueError("%s does not end in unit %s" % (datum, unit))
        end -= len(unit)

    m = BASE_NUMBER_PATTERN.match(datum, 0, end)
    if not m:
        raise ValueError("%s is not a valid number" % datum)
    v = float(m.group(0))

    pos = m.end()
    if m.group(2) is None:      # no decimal exponent -> a binary one may follow
        m2 = BINARY_EXPONENT.match(datum, pos, end)
        if m2:
            v = math.ldexp(v, int(m2.group(1)))
            pos = m2.end()

    if separator is not None:
        if not datum.startswith(separator, pos):
            raise ValueError("Missing separator %s in %s" % (separator, datum))
        pos += len(separator)
    else:
        while pos < end and datum[pos].isspace():
            pos += 1

    if pos < end:
        prefix_index = UNIT_PREFIXES.find(datum[pos])
        if prefix_index >= 0:
            prefix_index -= UNIT_PREFIXES_BASE
            pos += 1
            if pos < end and datum[pos] == "i":
                pos += 1
                v = math.ldexp(v, prefix_index * 10)
            else:
                v *= math.exp(math.log(1000.0) * prefix_index)

    if pos != end and unit is not None:
        raise ValueError("Unexpected characters between pos %d and %d in %s"
                         % (pos, end, datum))
    return v


def parse_human_bytes(value):
    """FBUtilities.parseHumanReadableBytes.  '8GiB' -> 8589934592, '1GB' -> 1000000000."""
    if isinstance(value, (int, float)):
        # Already a byte count (internal callers); Cassandra would reject the
        # string form, and the CLI hands us strings, so this stays permissive.
        return int(value)
    return int(parse_human_readable(value, None, "B"))


def parse_percent(value):
    """FBUtilities.parsePercent: '0.333' or '33%' -> 0.333."""
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).strip()
    if s.endswith("%"):
        return float(s[:-1].strip()) / 100.0
    return float(s)


def pretty_bytes(n):
    """Binary pretty-printer for reports (not a Cassandra port)."""
    if n is None:
        return "-"
    n = float(n)
    if math.isnan(n) or math.isinf(n):
        return str(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if abs(n) < 1024.0 or unit == "PiB":
            return "%d B" % int(n) if unit == "B" else "%.3g %s" % (n, unit)
        n /= 1024.0
