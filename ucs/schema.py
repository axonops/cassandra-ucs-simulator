"""Read a CQL schema so real table options can be used directly.

Accepts what `DESCRIBE TABLE` / `DESCRIBE KEYSPACE` emit, so the compaction
settings from a live cluster can be pasted in rather than retyped as flags.
This is a pragmatic scanner, not a CQL grammar: it locates statements, matches
brackets and quotes correctly, and pulls out the `WITH` options.  Column
definitions are skipped -- UCS does not care about them.
"""

import re
from dataclasses import dataclass, field

UCS_CLASS_NAMES = ("UnifiedCompactionStrategy",
                   "org.apache.cassandra.db.compaction.UnifiedCompactionStrategy")

# Options of a CQL compaction map that UCS understands; anything else is either
# a different strategy's option or one we deliberately do not model.
from .controller import UCSOptions


class SchemaError(ValueError):
    pass


@dataclass
class TableSchema:
    keyspace: str = None
    name: str = None
    options: dict = field(default_factory=dict)

    @property
    def full_name(self):
        return "%s.%s" % (self.keyspace or "?", self.name or "?")

    @property
    def compaction(self):
        return self.options.get("compaction") or {}


@dataclass
class KeyspaceSchema:
    name: str = None
    replication: dict = field(default_factory=dict)

    def replication_factor(self):
        """Total RF across datacentres, or None if it cannot be determined."""
        cls = str(self.replication.get("class", ""))
        if cls.endswith("SimpleStrategy"):
            rf = self.replication.get("replication_factor")
            return int(rf) if rf is not None else None
        total = 0
        found = False
        for k, v in self.replication.items():
            if k in ("class", "replication_factor"):
                continue
            try:
                total += int(v)
                found = True
            except (TypeError, ValueError):
                continue
        if found:
            return total
        rf = self.replication.get("replication_factor")
        return int(rf) if rf is not None else None


# ----------------------------------------------------------------- scanning --

def strip_comments(text):
    """Remove -- and // line comments and /* */ blocks, preserving strings."""
    out = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch == "'":
            j = i + 1
            while j < n:
                if text[j] == "'":
                    if j + 1 < n and text[j + 1] == "'":
                        j += 2
                        continue
                    break
                j += 1
            out.append(text[i:j + 1])
            i = j + 1
        elif text.startswith("--", i) or text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
        elif text.startswith("/*", i):
            j = text.find("*/", i)
            i = n if j < 0 else j + 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _split_statements(text):
    """Split on semicolons that are not inside quotes or brackets."""
    stmts, depth, start = [], 0, 0
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch == "'":
            i += 1
            while i < n:
                if text[i] == "'":
                    if i + 1 < n and text[i + 1] == "'":
                        i += 2
                        continue
                    break
                i += 1
        elif ch in "({[":
            depth += 1
        elif ch in ")}]":
            depth -= 1
        elif ch == ";" and depth == 0:
            stmts.append(text[start:i])
            start = i + 1
        i += 1
    if text[start:].strip():
        stmts.append(text[start:])
    return [s.strip() for s in stmts if s.strip()]


def _skip_ws(s, i):
    while i < len(s) and s[i].isspace():
        i += 1
    return i


def _parse_string(s, i):
    """Parse a single-quoted CQL string starting at s[i] == \"'\"."""
    assert s[i] == "'"
    i += 1
    buf = []
    while i < len(s):
        if s[i] == "'":
            if i + 1 < len(s) and s[i + 1] == "'":   # '' is an escaped quote
                buf.append("'")
                i += 2
                continue
            return "".join(buf), i + 1
        buf.append(s[i])
        i += 1
    raise SchemaError("unterminated string in schema")


def _parse_value(s, i):
    i = _skip_ws(s, i)
    if i >= len(s):
        return None, i
    if s[i] == "'":
        return _parse_string(s, i)
    if s[i] == "{":
        return _parse_map(s, i)
    if s[i] == "(":                      # e.g. CLUSTERING ORDER BY (c ASC)
        depth, j = 0, i
        while j < len(s):
            if s[j] == "(":
                depth += 1
            elif s[j] == ")":
                depth -= 1
                if depth == 0:
                    return s[i:j + 1], j + 1
            j += 1
        raise SchemaError("unbalanced parentheses in schema")
    j = i
    while j < len(s) and not s[j].isspace() and s[j] not in ",}":
        j += 1
    return s[i:j], j


def _parse_map(s, i):
    """Parse a CQL map literal { 'k': v, ... } into a dict."""
    assert s[i] == "{"
    i += 1
    out = {}
    while True:
        i = _skip_ws(s, i)
        if i >= len(s):
            raise SchemaError("unterminated map in schema")
        if s[i] == "}":
            return out, i + 1
        key, i = _parse_value(s, i)
        i = _skip_ws(s, i)
        if i < len(s) and s[i] == ":":
            i += 1
            val, i = _parse_value(s, i)
        else:
            val = None
        out[str(key)] = val
        i = _skip_ws(s, i)
        if i < len(s) and s[i] == ",":
            i += 1


_AND = re.compile(r"\bAND\b", re.IGNORECASE)


def _parse_with_clause(s):
    """Parse `k = v AND k = v ...` into a dict, ignoring valueless options."""
    options = {}
    i, n = 0, len(s)
    while i < n:
        i = _skip_ws(s, i)
        if i >= n:
            break
        # Read the option name: identifiers up to '=' or the next AND.
        j = i
        while j < n and (s[j].isalnum() or s[j] in "_.\"" or
                         (s[j] == " " and not _AND.match(s, _skip_ws(s, j)))):
            j += 1
        key = s[i:j].strip().strip('"').lower()
        i = _skip_ws(s, j)
        if i < n and s[i] == "=":
            value, i = _parse_value(s, i + 1)
            if key:
                options[key] = value
        else:
            # Valueless (COMPACT STORAGE) or bracketed (CLUSTERING ORDER BY ...).
            if i < n and s[i] == "(":
                _, i = _parse_value(s, i)
            if key:
                options.setdefault(key, True)
        i = _skip_ws(s, i)
        m = _AND.match(s, i)
        if m:
            i = m.end()
        elif i < n and not s[i:].strip():
            break
        elif i < n:
            # Unrecognised trailing text: advance to the next AND, or stop.
            m = _AND.search(s, i)
            if not m:
                break
            i = m.end()
    return options


_CREATE_TABLE = re.compile(
    r"CREATE\s+(?:TABLE|COLUMNFAMILY)\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r"(?:(?P<ks>[\"\w]+)\s*\.\s*)?(?P<name>[\"\w]+)\s*\(", re.IGNORECASE)

_CREATE_KEYSPACE = re.compile(
    r"CREATE\s+KEYSPACE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?P<name>[\"\w]+)", re.IGNORECASE)


def parse_schema(text):
    """Return (tables, keyspaces) found in a CQL script."""
    tables, keyspaces = [], []
    for stmt in _split_statements(strip_comments(text)):
        m = _CREATE_TABLE.search(stmt)
        if m:
            # Skip the column definitions by matching the opening parenthesis.
            depth, j = 0, m.end() - 1
            while j < len(stmt):
                if stmt[j] == "(":
                    depth += 1
                elif stmt[j] == ")":
                    depth -= 1
                    if depth == 0:
                        break
                j += 1
            rest = stmt[j + 1:]
            wm = re.search(r"\bWITH\b", rest, re.IGNORECASE)
            options = _parse_with_clause(rest[wm.end():]) if wm else {}
            tables.append(TableSchema(
                keyspace=(m.group("ks") or "").strip('"') or None,
                name=m.group("name").strip('"'),
                options=options))
            continue
        m = _CREATE_KEYSPACE.search(stmt)
        if m:
            wm = re.search(r"\bWITH\b", stmt, re.IGNORECASE)
            options = _parse_with_clause(stmt[wm.end():]) if wm else {}
            repl = options.get("replication")
            keyspaces.append(KeyspaceSchema(
                name=m.group("name").strip('"'),
                replication=repl if isinstance(repl, dict) else {}))
    return tables, keyspaces


# ------------------------------------------------------------ interpretation --

def select_table(tables, wanted=None):
    """Pick the table to simulate, by `ks.name` or `name` if given."""
    if not tables:
        raise SchemaError("no CREATE TABLE statement found in the schema")
    if wanted:
        w = wanted.lower()
        for t in tables:
            if w in (t.full_name.lower(), (t.name or "").lower()):
                return t
        raise SchemaError("table %s not found; schema has %s"
                          % (wanted, ", ".join(t.full_name for t in tables)))
    if len(tables) > 1:
        raise SchemaError(
            "schema defines %d tables (%s); choose one with --table"
            % (len(tables), ", ".join(t.full_name for t in tables)))
    return tables[0]


def ucs_options_from_table(table):
    """Map a table's `compaction` map onto UCS options.

    Raises if the table does not use UCS -- the simulator implements no other
    strategy, and silently substituting one would be worse than failing.
    """
    compaction = table.compaction
    if not compaction:
        raise SchemaError("%s has no compaction options in the schema"
                          % table.full_name)
    cls = str(compaction.get("class", ""))
    short = cls.rsplit(".", 1)[-1]
    if short not in ("UnifiedCompactionStrategy",):
        raise SchemaError(
            "%s uses %s; this simulator only implements UnifiedCompactionStrategy"
            % (table.full_name, cls or "an unspecified strategy"))
    known = set(UCSOptions.TABLE_OPTIONS)
    opts, ignored = {}, []
    for k, v in compaction.items():
        if k == "class":
            continue
        if k in known:
            opts[k] = v
        else:
            ignored.append(k)
    return opts, ignored


def schema_notes(table, keyspace=None):
    """Things in the schema that affect results but are not modelled."""
    notes = []
    o = table.options

    def num(key):
        try:
            return float(str(o.get(key)))
        except (TypeError, ValueError):
            return None

    ttl = num("default_time_to_live")
    if ttl:
        notes.append(
            "default_time_to_live=%g: this table expires data, but SSTable "
            "expiration is not modelled, so counts here will be pessimistic."
            % ttl)
    gc = num("gc_grace_seconds")
    if gc == 0:
        notes.append("gc_grace_seconds=0: tombstone handling is not modelled.")
    period = num("memtable_flush_period_in_ms")
    if period:
        notes.append(
            "memtable_flush_period_in_ms=%g: time-based flushes are not "
            "modelled; set --write-rate and --memtable-flush-threshold to match."
            % period)
    comp = o.get("compression")
    if isinstance(comp, dict) and str(comp.get("class", "")).lower() not in ("", "none"):
        notes.append(
            "compression is enabled (%s): all sizes here are on-disk bytes, so "
            "supply compressed figures." % str(comp.get("class")).rsplit(".", 1)[-1])
    if keyspace is not None and keyspace.replication_factor():
        notes.append("keyspace %s has RF %d; pass --nodes to derive the owned "
                     "token fraction from it."
                     % (keyspace.name, keyspace.replication_factor()))
    return notes


def load_schema(path_or_text, wanted_table=None):
    """Load from a file path, '-' for stdin, or a literal CQL string."""
    import sys
    text = path_or_text
    if path_or_text == "-":
        text = sys.stdin.read()
    elif "\n" not in path_or_text and "(" not in path_or_text:
        with open(path_or_text) as f:
            text = f.read()
    elif not re.search(r"\bCREATE\b", path_or_text, re.IGNORECASE):
        with open(path_or_text) as f:
            text = f.read()
    tables, keyspaces = parse_schema(text)
    table = select_table(tables, wanted_table)
    ks = None
    for k in keyspaces:
        if table.keyspace and k.name.lower() == table.keyspace.lower():
            ks = k
            break
    else:
        ks = keyspaces[0] if len(keyspaces) == 1 else None
    return table, ks
