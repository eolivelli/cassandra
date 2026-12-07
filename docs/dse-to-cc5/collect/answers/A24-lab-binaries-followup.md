# A24 — Lab binaries follow-up (after A18)

## Q24.01 — What the DDAC tarball contains

The `:dse-db:distTar` Gradle task produces a **DDAC (DataStax Distribution of Apache Cassandra)** tarball named `ddac-<version>-bin.tar.gz`. It is **not** a full DSE build.

### Contents of the DDAC tarball (from `dse-db/build.gradle:802–867`)

| Component | Present? | Details |
|---|---|---|
| `com.datastax.bdp.gms.DseState` | **Yes** | In `dse-db/src/java/com/datastax/bdp/gms/DseState.java:79`; publishes `DSE_GOSSIP_STATE` via gossip (ApplicationState.DSE_GOSSIP_STATE) |
| `com.datastax.bdp.db.upgrade.ClusterVersionBarrier` | **Yes** | In `dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:40` |
| `com.datastax.bdp.db.nodes.*` | **Partial** | NodeSync service (`NodeSyncService`, `IncrementalNodeSyncTracker`, etc.) and `NodesSystemViews` are present; `DseSimpleSnitch` is **not** (it lives in `dse-core`) |
| `DseSimpleSnitch` | **No** | Only in `dse-core/src/main/java/com/datastax/bdp/snitch/DseSimpleSnitch.java:28` |
| `nodesync` service | **Yes** | Full implementation in `dse-db/src/java/com/datastax/bdp/db/nodesync/`; `nodetool nodesyncservice` commands included (bin/nodesync) |
| `dse.yaml` loading | **No** | Only `cassandra.yaml` is loaded. `DseConfigurationLoader` (which loads `dse.yaml`) is in `dse-core`, not `dse-db`. The launcher sets `-Ddse.server=true` but uses `CassandraDaemon` as main class. |
| `bin/dse` launcher | **No** | Only `bin/cassandra` launcher present (dse-db/bin/cassandra). The launcher sets `classname="org.apache.cassandra.service.CassandraDaemon"` (line 263) and `-Ddse.server=true` (line 326). |

### What a DDAC node publishes in gossip

| Gossip state | Value / Behavior |
|---|---|
| `DSE_GOSSIP_STATE` (`ApplicationState.DSE_GOSSIP_STATE`) | **Present**. Published by `DseState.initialLocalApplicationState()` (DseState.java:117–140). Contains: `cluster_name`, `partitioner_name`, `workload`/`workloads`, `graph` (false), `dse_version` (e.g., "6.9.25"), `server_id`, `active` (false initially). |
| `NET_VERSION` (`ApplicationState.NET_VERSION`) | **Present**. Value = `MessagingService.current_version.protocolVersion().handshakeVersion`. For DDAC 6.9.25, `current_version = DSE_697` (MessagingService.java:81), protocol version `dse(6)`, handshake version = `6 << 8 = 1536`. |
| `RELEASE_VERSION` | **Present**. Set to `ProductVersion.getReleaseVersionString()` = "4.0.0.6925" (ProductVersion.java:103–107). |

### Messaging handshake

- **DDAC handshake version**: 1536 (`DSE_697` → `dse(6)` → handshakeVersion = 6 << 8)
- **Full DSE 6.9 handshake version**: Also 1536 (same `DSE_697` current_version)
- **OSS 3.0.14 handshake version**: 11 (`OSS_3014` → `oss(11)` → handshakeVersion = 11)

**Conclusion**: DDAC's messaging handshake is **identical to full DSE 6.9** (both use `DSE_697` as `current_version`). It is **NOT compatible with OSS 3.0.14** (different protocol version namespace and handshake version). A DDAC node will negotiate DSE protocol with another DSE/DDAC node, but will fall back to OSS protocol only if the peer is OSS and the handshake version comparison allows it (which it doesn't, because DSE handshake versions are shifted by 8 bits).

### Is DDAC an acceptable stand-in for the lab?

- **For gossip/compatibility testing with DSE 6.9**: **Yes** — same `DSE_GOSSIP_STATE`, same `NET_VERSION`, same messaging protocol (`DSE_697`).
- **For testing DSE-specific features (Search, Graph, Analytics, Advanced Replication, DSEFS, etc.)**: **No** — those modules are in `dse-core`, `dse-search`, `dse-graph`, `dse-spark`, etc., not in `dse-db`.
- **For testing `dse.yaml` configuration**: **No** — DDAC only loads `cassandra.yaml`.
- **For testing `DseSimpleSnitch`**: **No** — not included.
- **For testing `bin/dse` launcher**: **No** — only `bin/cassandra`.

---

## Q24.02 — Obtaining the exact released 6.9.25 tarball

**The exact download URL and checksum are NOT in the DSE source tree.** This is external DataStax release infrastructure information.

### Typical DataStax download pattern (historical)

| Artifact | URL pattern | Account required |
|---|---|---|
| DSE 6.9.25 tarball | `https://downloads.datastax.com/enterprise/dse-6.9.25.tar.gz` | DataStax Academy account (free registration) |
| Checksum (SHA256) | `https://downloads.datastax.com/enterprise/dse-6.9.25.tar.gz.sha256` | Same account |
| Alternative (archive) | `https://archive.datastax.com/enterprise/dse-6.9.25.tar.gz` | May require support contract |

**Note**: As of 2024, DataStax has been acquired by Astra/Progress and download locations may have changed. The authoritative source is the DataStax/Progress support portal or the DSE release notes.

**If you can place the tarball/checksum for the lab**: The collector cannot upload binaries to this repository. The tarball (~1GB) and checksum should be placed in an internal artifact repository (e.g., Artifactory, Nexus) or shared network location accessible to the lab infrastructure.

---

## Q24.03 — `MessageSerializerTest` at `OSS_3014`, what it proves

### Test parameters (MessageSerializerTest.java:92–100)

The test runs with 5 `MessagingVersion` values:
- `MessagingService.current_version` (DSE_697 in DDAC)
- `DSE_60`
- `OSS_40`
- `OSS_3014`
- `OSS_30`

Each test method executes once per version.

### Assertions that run for `OSS_3014`

Since `OSS_3014.isDSE() == false`, the test uses `OSSMessageSerializer` (not `MessageSerializer`). The following assertions run:

| Test method | What it verifies (for OSS_3014) |
|---|---|
| `decode_BadMagic` | OSS protocol magic number (0xCA55) is checked; DSE protocol has no magic in message body (only in handshake) |
| `decode_BadVerb` | Invalid verb ID causes `IllegalArgumentException` |
| `decode_HappyPath_OneWayRequest_NoParameters` | GOSSIP.SHUTDOWN request round-trip: message ID, from address, verb |
| `decode_HappyPath_OneWayRequest_WithParameters` | Same with custom parameters (but OSS ignores custom params, uses legacy callback param) |
| `decode_HappyPath_Request_NoParameters` | GOSSIP.ECHO request round-trip |
| `decode_HappyPath_Request_WithParameters` | Request with parameters |
| `decode_HappyPath_Request_WithForwards` | Request with forward addresses |
| `decode_HappyPath_Request_WithTracing` | Request with tracing session info |
| `decode_HappyPath_Response_NoParameters` | Response round-trip |
| `decode_HappyPath_Response_WithParameters` | Response with parameters |
| `decode_HappyPath_Response_Failure` | Failure response |
| `decode_HappyPath_Repair_Request` | **Skipped** for OSS_3014 (repair group version is null for OSS versions < 4.0) |
| `decode_WithPartialData` | Streaming decode: message only decoded when all bytes available |
| `decode_TrySkipPayload` | **Runs for OSS_3014** (see below) |

### `READS.SINGLE_READ` round trip at `OSS_3014` (decode_TrySkipPayload, lines 378–426)

For `OSS_3014`, this test:
1. Creates a `SinglePartitionReadCommand` (full partition read) with a simple table schema
2. Serializes it as a **request** (Verbs.READS.SINGLE_READ) and as a **response** (ReadResponse)
3. Deserializes the request using `serializer.deserializeTrySkipPayload()` (skips payload) and full `deserialize()`
4. Deserializes the response using full `deserialize()`
5. **Assertions**:
   - Request: `requestOut.payload() == null` (payload skipped), `serializedSize(requestOut) == serializedSize(requestIn) - requestIn.payloadSerializedSizeFor(version)`
   - Response: Both `responseIn` and `responseOut` payloads are `ReadResponse` instances
   - **Digest comparison**: `((ReadResponse) responseIn.payload()).digest(fullPartitionRead) == ((ReadResponse) responseOut.payload()).digest(fullPartitionRead)`
   - Full serialized size equality for response

**What it proves**: At `OSS_3014`, the OSS message serializer correctly round-trips `READS.SINGLE_READ` requests and responses, including:
- Request: partition key, command type, timestamp, consistency level, page size, filter (skipped in try-skip)
- Response: `ReadResponse` with digest matching the original command

**What it does NOT prove**: It does not test DSE-specific verbs (NodeSync, Backup, Auth DSE versions), DSE-specific message parameters, or the DSE protocol framing (no magic, different header format). The `OSS_3014` parameter only validates OSS 3.0.14 wire compatibility.