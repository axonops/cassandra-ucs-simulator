-- An example table for the simulator, in the shape DESCRIBE TABLE emits.
--
-- The compaction settings are the interesting part: Unified Compaction with a
-- large target SSTable size and a shard-growth exponent, which is the
-- configuration this simulator was built to reason about. Point the tools at
-- your own DESCRIBE TABLE output instead of this file to use real settings:
--
--   cqlsh -e "DESCRIBE TABLE my_keyspace.my_table" > table.cql
--   python3 ucs_sim.py analyze --schema table.cql --flush-size 512MiB state.json

CREATE KEYSPACE demo WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': '3'}
  AND durable_writes = true;

CREATE TABLE demo.records_by_id (
    id text,
    value text,
    source text,
    PRIMARY KEY (id, value)
) WITH CLUSTERING ORDER BY (value ASC)
    AND additional_write_policy = '99p'
    AND bloom_filter_fp_chance = 0.01
    AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}
    AND comment = 'wide dataset, no TTLs and no deletes'
    AND compaction = {'class': 'org.apache.cassandra.db.compaction.UnifiedCompactionStrategy',
                      'scaling_parameters': 'T4, T4, N',
                      'target_sstable_size': '8GiB',
                      'sstable_growth': '0.3333333333333333',
                      'base_shard_count': '4',
                      'min_sstable_size': '256MiB',
                      'max_sstables_to_compact': '512'}
    AND compression = {'chunk_length_in_kb': '16', 'class': 'org.apache.cassandra.io.compress.LZ4Compressor'}
    AND crc_check_chance = 1.0
    AND default_time_to_live = 0
    AND gc_grace_seconds = 864000
    AND memtable_flush_period_in_ms = 0
    AND speculative_retry = '99p';
