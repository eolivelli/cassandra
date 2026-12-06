#!/bin/bash
set -euo pipefail

# reproduce.sh - DSE 6.9.26 two-node cluster reproduction script
# Usage: ./reproduce.sh <artefacts_dir> <dse_tarball_path>

ARTEFACTS_DIR="${1:-/tmp/artefacts}"
DSE_TARBALL="${2:-/tmp/dse-lab/dse-6.9.26-0c77b67.tar.gz}"

mkdir -p "$ARTEFACTS_DIR"

# Extract DSE tarball if not already extracted
DSE_HOME="/tmp/dse-lab/dse-6.9.26-0c77b67"
if [ ! -d "$DSE_HOME" ]; then
    mkdir -p /tmp/dse-lab
    tar -xzf "$DSE_TARBALL" -C /tmp/dse-lab
fi

# Ensure loopback alias exists
ip addr add 127.0.0.2/8 dev lo 2>/dev/null || true

# Node 1 config
NODE1_CONF="/tmp/dse-node/conf"
NODE1_DATA="/tmp/dse-node/data"
NODE1_LOGS="/tmp/dse-node/logs"
mkdir -p "$NODE1_CONF" "$NODE1_DATA/data" "$NODE1_DATA/commitlog" "$NODE1_DATA/saved_caches" "$NODE1_DATA/hints" "$NODE1_DATA/metadata" "$NODE1_LOGS"

# Step 1: Copy stock conf files FIRST
cp -r "$DSE_HOME/resources/cassandra/conf/"* "$NODE1_CONF/"

# Step 2: Write minimal cassandra.yaml ON TOP of stock conf
cat > "$NODE1_CONF/cassandra.yaml" << 'YAML'
cluster_name: 'Test Cluster'
num_tokens: 8
data_file_directories:
    - /tmp/dse-node/data/data
commitlog_directory: /tmp/dse-node/data/commitlog
cdc_raw_directory: /tmp/dse-node/data/cdc_raw
saved_caches_directory: /tmp/dse-node/data/saved_caches
hints_directory: /tmp/dse-node/data/hints
seed_provider:
    - class_name: org.apache.cassandra.locator.SimpleSeedProvider
      parameters:
          - seeds: "127.0.0.1"
listen_address: 127.0.0.1
broadcast_address: 127.0.0.1
rpc_address: 127.0.0.1
native_transport_port: 9042
storage_port: 7000
ssl_storage_port: 7001
metadata_directory: /tmp/dse-node/data/metadata
endpoint_snitch: com.datastax.bdp.snitch.DseSimpleSnitch
commitlog_sync: periodic
commitlog_sync_period_in_ms: 10000
partitioner: org.apache.cassandra.dht.Murmur3Partitioner
authenticator: AllowAllAuthenticator
authorizer: AllowAllAuthorizer
role_manager: CassandraRoleManager
YAML

# Step 3: Set JMX port for node 1
sed -i 's/JMX_PORT="7199"/JMX_PORT="7199"/' "$NODE1_CONF/cassandra-env.sh"

# Start node 1
CASSANDRA_CONF="$NODE1_CONF" CASSANDRA_LOG_DIR="$NODE1_LOGS" CASSANDRA_HOME="$DSE_HOME" \
  "$DSE_HOME/bin/dse" cassandra -f > "$NODE1_LOGS/startup.log" 2>&1 &
NODE1_PID=$!
sleep 30

# Wait for node 1 to be ready
for i in {1..30}; do
    if timeout 5 "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "SELECT now() FROM system.local" >/dev/null 2>&1; then
        break
    fi
    sleep 2
done

# Node 2 config
NODE2_CONF="/tmp/dse-node2/conf"
NODE2_DATA="/tmp/dse-node2/data"
NODE2_LOGS="/tmp/dse-node2/logs"
mkdir -p "$NODE2_CONF" "$NODE2_DATA/data" "$NODE2_DATA/commitlog" "$NODE2_DATA/saved_caches" "$NODE2_DATA/hints" "$NODE2_DATA/metadata" "$NODE2_LOGS"

# Step 1: Copy stock conf files FIRST
cp -r "$DSE_HOME/resources/cassandra/conf/"* "$NODE2_CONF/"

# Step 2: Write minimal cassandra.yaml ON TOP of stock conf
cat > "$NODE2_CONF/cassandra.yaml" << 'YAML'
cluster_name: 'Test Cluster'
num_tokens: 8
data_file_directories:
    - /tmp/dse-node2/data/data
commitlog_directory: /tmp/dse-node2/data/commitlog
cdc_raw_directory: /tmp/dse-node2/data/cdc_raw
saved_caches_directory: /tmp/dse-node2/data/saved_caches
hints_directory: /tmp/dse-node2/data/hints
seed_provider:
    - class_name: org.apache.cassandra.locator.SimpleSeedProvider
      parameters:
          - seeds: "127.0.0.1"
listen_address: 127.0.0.2
broadcast_address: 127.0.0.2
rpc_address: 127.0.0.2
native_transport_port: 9043
storage_port: 7000
ssl_storage_port: 7001
metadata_directory: /tmp/dse-node2/data/metadata
endpoint_snitch: com.datastax.bdp.snitch.DseSimpleSnitch
commitlog_sync: periodic
commitlog_sync_period_in_ms: 10000
partitioner: org.apache.cassandra.dht.Murmur3Partitioner
authenticator: AllowAllAuthenticator
authorizer: AllowAllAuthorizer
role_manager: CassandraRoleManager
YAML

# Step 3: Set JMX port for node 2
sed -i 's/JMX_PORT="7199"/JMX_PORT="7200"/' "$NODE2_CONF/cassandra-env.sh"

# Start node 2
CASSANDRA_CONF="$NODE2_CONF" CASSANDRA_LOG_DIR="$NODE2_LOGS" CASSANDRA_HOME="$DSE_HOME" \
  "$DSE_HOME/bin/dse" cassandra -f > "$NODE2_LOGS/startup.log" 2>&1 &
NODE2_PID=$!
sleep 60

# Wait for node 2 to join
for i in {1..60}; do
    if timeout 5 "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "SELECT * FROM system.peers" 2>/dev/null | grep -q 127.0.0.2; then
        break
    fi
    sleep 2
done

# Create test schema
CQLSH_PYTHON=/home/eolivelli/.pyenv/versions/3.11.9/bin/python3
"$CQLSH_PYTHON" "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 << 'CQL'
CREATE KEYSPACE test_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2};
USE test_ks;
CREATE TYPE addr (street text, zip int);
CREATE TABLE t (id int, ck text, v text, n bigint, l list<int>, m map<text,int>, fu frozen<addr>, u addr, tp frozen<tuple<int,text>>, s int static, PRIMARY KEY (id,ck));
CREATE TABLE c (id int PRIMARY KEY, cnt counter);
CREATE CUSTOM INDEX t_v_sai ON t(v) USING 'StorageAttachedIndex';
CQL

# Insert 200 rows
for id in {1..50}; do
    for ck in ck1 ck2; do
        "$CQLSH_PYTHON" "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "
        USE test_ks;
        INSERT INTO t (id, ck, v, n, l, m, fu, u, tp, s) 
        VALUES ($id, '$ck', 'val$id', $((id*100)), [$id, $((id+1))], {'k': $id}, {street: 'Street$id', zip: $((10000+id))}, {street: 'Ave$id', zip: $((20000+id))}, ($id, 'tuple$id'), $(( (id/10+1)*10 )));
        "
    done
done

# Update counter
"$CQLSH_PYTHON" "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "USE test_ks; UPDATE c SET cnt = cnt + 1 WHERE id = 1; UPDATE c SET cnt = cnt + 5 WHERE id = 2; UPDATE c SET cnt = cnt + 10 WHERE id = 3"

# Delete operations
"$CQLSH_PYTHON" "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "USE test_ks; DELETE FROM t WHERE id = 1; DELETE v FROM t WHERE id = 2 AND ck = 'ck1'; DELETE FROM t WHERE id = 3 AND ck >= 'ck1' AND ck <= 'ck2'; UPDATE c SET cnt = cnt + 100 WHERE id = 1"

# Flush
"$DSE_HOME/bin/nodetool" -p 7199 flush test_ks

# Capture artefacts
cp "$NODE1_DATA/metadata/nodes/local" "$ARTEFACTS_DIR/node1-nodes-local.msgpack"
cp "$NODE1_DATA/metadata/nodes/peers" "$ARTEFACTS_DIR/node1-nodes-peers.msgpack"
cp "$NODE2_DATA/metadata/nodes/local" "$ARTEFACTS_DIR/node2-nodes-local.msgpack"
cp "$NODE2_DATA/metadata/nodes/peers" "$ARTEFACTS_DIR/node2-nodes-peers.msgpack"

# Truncate counter table and capture after-truncate local
"$CQLSH_PYTHON" "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "USE test_ks; TRUNCATE c"
cp "$NODE1_DATA/metadata/nodes/local" "$ARTEFACTS_DIR/node1-nodes-local-after-truncate.msgpack"

# Capture startup.log (first 400 lines of node2 startup)
head -400 "$NODE2_LOGS/startup.log" > "$ARTEFACTS_DIR/startup.log"

# Capture commitlog sample (first 64 bytes)
find "$NODE1_DATA/commitlog" -name "CommitLog-*.log" -type f | head -1 | xargs xxd -l 64 > "$ARTEFACTS_DIR/commitlog-sample.log"

# Capture schema
"$CQLSH_PYTHON" "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "DESCRIBE KEYSPACE test_ks" > "$ARTEFACTS_DIR/schema-test-ks.txt"
"$CQLSH_PYTHON" "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "SELECT JSON * FROM system_schema.tables WHERE keyspace_name = 'test_ks'" > "$ARTEFACTS_DIR/system-schema-tables.json"
"$CQLSH_PYTHON" "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "SELECT JSON * FROM system_schema.columns WHERE keyspace_name = 'test_ks'" > "$ARTEFACTS_DIR/system-schema-columns.json"
"$CQLSH_PYTHON" "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "SELECT JSON * FROM system_schema.types WHERE keyspace_name = 'test_ks'" > "$ARTEFACTS_DIR/system-schema-types.json"
"$CQLSH_PYTHON" "$DSE_HOME/bin/cqlsh" 127.0.0.1 9042 -e "SELECT JSON * FROM system_schema.indexes WHERE keyspace_name = 'test_ks'" > "$ARTEFACTS_DIR/system-schema-indexes.json"

# Capture sstable components and metadata
SSTABLE_DIR=$(find "$NODE1_DATA/data/test_ks" -name "t-*-Data.db" -type f | head -1 | xargs dirname)
for f in "$SSTABLE_DIR"/bb-1-bti-*; do
    cp "$f" "$ARTEFACTS_DIR/$(basename "$f")"
done
"$DSE_HOME/resources/cassandra/tools/bin/sstablemetadata" "$SSTABLE_DIR/bb-1-bti-Data.db" > "$ARTEFACTS_DIR/sstablemetadata-t.txt" 2>&1

# Clean shutdown
kill $NODE1_PID $NODE2_PID
wait $NODE1_PID $NODE2_PID 2>/dev/null || true

echo "Artefacts written to $ARTEFACTS_DIR"
