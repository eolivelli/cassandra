#!/bin/bash
# Reproduce DSE 6.9.26-0c77b67 single-node lab
# Run from repository root: docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/

set -euo pipefail

TARBALL="../../../../../../bdp/build/dse-6.9.26-0c77b67-bin.tar.gz"
EXTRACT_DIR="/tmp/dse-lab/dse-6.9.26-0c77b67"
NODE_DIR="/tmp/dse-node"
CONF_DIR="${NODE_DIR}/conf"
DATA_DIR="${NODE_DIR}/data"
LOG_DIR="${NODE_DIR}/logs"

# 1. Verify tarball
echo "Verifying tarball SHA-256..."
sha256sum "${TARBALL}" | grep -q "2b082734e92f12fc9d74de87359236a74df1fa16d45bb1b4abd743243a13daf5" \
  || { echo "SHA-256 mismatch"; exit 1; }

# 2. Extract if needed
if [[ ! -d "${EXTRACT_DIR}" ]]; then
  echo "Extracting tarball..."
  mkdir -p "$(dirname "${EXTRACT_DIR}")"
  tar -xzf "${TARBALL}" -C "$(dirname "${EXTRACT_DIR}")"
fi

# 3. Prepare node directories
mkdir -p "${DATA_DIR}/data" "${DATA_DIR}/commitlog" "${DATA_DIR}/cdc_raw" \
         "${DATA_DIR}/saved_caches" "${DATA_DIR}/hints" "${DATA_DIR}/metadata" \
         "${LOG_DIR}" "${CONF_DIR}"

# 4. Write minimal cassandra.yaml
cat > "${CONF_DIR}/cassandra.yaml" <<'YAML'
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
YAML

# 5. Copy other required configs from tarball
cp -r "${EXTRACT_DIR}/resources/cassandra/conf/"* "${CONF_DIR}/" 2>/dev/null || true
cp -r "${EXTRACT_DIR}/resources/dse/conf/"* "${CONF_DIR}/" 2>/dev/null || true

# 6. Start DSE (foreground, logs to file)
export CASSANDRA_LOG_DIR="${LOG_DIR}"
cd "${EXTRACT_DIR}"
CASSANDRA_CONF="${CONF_DIR}" bin/dse cassandra -f > "${LOG_DIR}/system.log" 2>&1 &
DSE_PID=$!
echo "DSE started with PID ${DSE_PID}"

# 7. Wait for native transport
echo "Waiting for native transport on 127.0.0.1:9042..."
for i in {1..60}; do
  if nc -z 127.0.0.1 9042 2>/dev/null; then
    echo "Native transport ready"
    break
  fi
  sleep 2
done

# 8. Run nodetool commands
CASSANDRA_CONF="${CONF_DIR}" bin/nodetool gossipinfo
CASSANDRA_CONF="${CONF_DIR}" bin/nodetool describecluster
CASSANDRA_CONF="${CONF_DIR}" bin/nodetool version
CASSANDRA_CONF="${CONF_DIR}" bin/nodetool status
CASSANDRA_CONF="${CONF_DIR}" bin/dsetool status

# 9. CQL queries (requires Python 3.8-3.13)
export CQLSH_PYTHON="/usr/bin/python3"  # adjust if needed
CASSANDRA_CONF="${CONF_DIR}" bin/cqlsh -e "SELECT JSON * FROM system.local"

# 10. Create test schema and data
CASSANDRA_CONF="${CONF_DIR}" bin/cqlsh -e "
CREATE KEYSPACE IF NOT EXISTS test_ks WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE IF NOT EXISTS test_ks.test_table (id UUID PRIMARY KEY, name TEXT, value INT, ts TIMESTAMP);
"

# 11. Insert data and flush
# (Use python cassandra-driver or cqlsh COPY/INSERT)

# 12. Flush and inspect sstables
CASSANDRA_CONF="${CONF_DIR}" bin/nodetool flush test_ks
find "${DATA_DIR}/data/test_ks" -name "*.db" -ls

# 13. Stop DSE
kill ${DSE_PID}
wait ${DSE_PID} 2>/dev/null || true