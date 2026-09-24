# Q18 — Tests, fixtures, binaries (follow-up to Q11)

### Q18.01 — `MessageSerializerTest`
Which messaging versions it iterates (does it include `OSS_3014` and `OSS_40`?), which verbs/payloads
it round-trips, whether it compares against golden bytes or only round-trips, and where golden
files live if any (`test/data/serialization/<version>/...`).

### Q18.02 — `AbstractSerializationsTester` fixtures
List the fixture file names and the messaging version they were written with, per test class
(`SerializationsTest`, `ReadMessageTest`, …). If fixtures for `OSS_30`/`OSS_3014` exist they are the
closest thing to a golden reference we can get without a running node: report their exact paths.

### Q18.03 — `HandshakeProtocolTest` / `CrossClusterNodesTest`
Method names and one-line expectations, with any literal byte arrays (hex) used.

### Q18.04 — `LegacySSTableTest`
What is verified for each legacy version (open only? read every partition and compare to a
reference? scrub? compaction?), which writer produced `ca/` and `cb/` fixtures, and whether
fixtures include `Statistics.db` written with `isTransient`/`tokenSpaceCoverage` fields.

### Q18.05 — Yaml loader
Read `YamlConfigurationLoader` (DSE): does it reject unknown `cassandra.yaml` keys ("Invalid yaml.
Please remove properties …") or ignore them? Quote the exact message text. Same for `dse.yaml`.

### Q18.06 — Bundled drivers and tools
Exact versions and artifact names of the Java driver(s) bundled for `cqlsh`/tools and the Python
driver bundled for `cqlsh`, and whether `cqlsh` pins a protocol version.

### Q18.07 — Building a tarball
The exact Gradle task that produces the distribution tarball, the output path, the approximate
build time, and whether a tarball built from the tag is functionally identical to the released one
(licence, bundled Java, Spark/Solr parts). If you can build it, say where you can put it for us.

### Q18.08 — Docker
The Docker image name/tag scheme for 6.9.x, the environment variables the image reads
(`DS_LICENSE`, `CLUSTER_NAME`, `SEEDS`, …), and whether the image can run the Cassandra-only
workload with a custom `cassandra.yaml` mounted.
