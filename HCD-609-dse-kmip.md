# HCD-609: DSE KMIP Key Provider Collection

- **DSE version and tag:** 6.9.26 (`6.9.26`)
- **DSE 6.9.26 commit:** 63235847764
- **DSE 6.8 comparison version:** 6.8.65 (`71fa3beb6be`, no differences found in KMIP implementation)
- **Date:** 2025-02-18
- **Author:** Bob

### KMIP source files in DSE 6.9.26
```
dse-core/src/main/java/com/datastax/bdp/DseModule.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProvider.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProviderFactory.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipSystemKey.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/LocalSystemKey.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/SystemKey.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/CloseableKmip.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipAttributes.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHosts.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHostsMXBean.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/CliHelp.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/DestroyKey.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/ExpireKey.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/KmipCommand.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/KmipCommands.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/ListKeys.java
dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/RevokeKey.java
dse-core/src/main/java/com/datastax/bdp/config/Config.java
dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java
dse-core/src/main/java/com/datastax/bdp/config/DseConfigurationLoader.java
dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java
dse-core/src/main/java/com/datastax/bdp/config/SystemTableEncryptionOptions.java
dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java
dse-core/src/main/java/com/datastax/bdp/tools/DseToolCommands.java
dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java
dse-db/src/java/org/apache/cassandra/config/SystemTableEncryptionOptions.java
dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java
```

### KMIP build and configuration files in DSE 6.9.26
```
build.properties
dse-core/build.gradle
dse-graph/build.gradle
dse-spark/build.gradle
gradle/license.gradle
```

---

## C1 — Which KMIP client

| Question | Answer | file:line |
|---|---|---|
| Does DSE use a third-party KMIP library? yes/no | yes | `dse-core/build.gradle:130` |
| If yes: Maven coordinates `group:artifact:version` (from DSE's build files) | `com.cryptsoft:kmip:2.0.1m` | `dse-core/build.gradle:130`, `build.properties:120` |
| If yes: its license (from the build file or the jar's license file) | Commercial third-party library from Cryptsoft Pty Ltd (excluded from open-source license packaging checks) | `gradle/license.gradle:385` |
| If no: the package that holds DSE's own KMIP code | N/A (uses Cryptsoft library) | N/A |
| The class that implements `KmipKeyProviderFactory` (full name) | `com.datastax.bdp.cassandra.crypto.KmipKeyProviderFactory` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProviderFactory.java:30` |
| The class that implements the key provider (full name) | `com.datastax.bdp.cassandra.crypto.KmipKeyProvider` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProvider.java:29` |

### KMIP Classes and Responsibilities

| Class | What it does |
|---|---|
| `com.datastax.bdp.cassandra.crypto.KmipKeyProviderFactory` | Creates and caches `KmipKeyProvider` instances keyed by host and options |
| `com.datastax.bdp.cassandra.crypto.KmipKeyProvider` | Implements `IMultiKeyProvider` for SSTable encryption, writing/reading KMIP chunk headers |
| `com.datastax.bdp.cassandra.crypto.KmipSystemKey` | Implements `SystemKey` for commitlog, hints, and configuration encryption via KMIP URLs |
| `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | Manages key retrieval, creation, attribute parsing, and Caffeine key caching |
| `com.datastax.bdp.cassandra.crypto.kmip.KmipHosts` | Registry and JMX bean managing all configured KMIP host instances |
| `com.datastax.bdp.cassandra.crypto.kmip.CloseableKmip` | Subclass of Cryptsoft `Kmip` implementing `AutoCloseable` |
| `com.datastax.bdp.cassandra.crypto.kmip.FailoverManager` | Manages multi-host connections, failover, validation, and connection creation |
| `com.datastax.bdp.cassandra.crypto.kmip.KmipAttributes` | Helper for extracting and constructing standard and custom KMIP TTLV attributes |
| `com.datastax.bdp.cassandra.crypto.kmip.cli.KmipCommand` | Base class for KMIP CLI commands invoked via `dsetool managekmip` |
| `com.datastax.bdp.cassandra.crypto.kmip.cli.ListKeys` | CLI command to list keys and their attributes on a KMIP server |
| `com.datastax.bdp.cassandra.crypto.kmip.cli.ExpireKey` | CLI command to set Protect Stop Date attribute on a key |
| `com.datastax.bdp.cassandra.crypto.kmip.cli.RevokeKey` | CLI command to revoke a key with a revocation reason code |
| `com.datastax.bdp.cassandra.crypto.kmip.cli.DestroyKey` | CLI command to permanently destroy a Pre-Active or Deactivated key |
| `com.cryptsoft.kmip.Kmip` | Cryptsoft client class providing high-level KMIP operations (locate, create, get, etc.) |
| `com.cryptsoft.kmip.TlsKmipConnection` | Cryptsoft connection class establishing TLS socket connections to KMIP servers |

### Copyright Header Text
The first 3 lines of DSE KMIP source files are:
```
/**
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */
```
None of these DSE files say they contain third-party code.

### Differences in 6.8.65
no difference (`build.properties:110` in 6.8.65 uses identical `kmipVersion = 2.0.1m` and identical Java source files).

---

## C2 — Protocol and connection

| Question | Answer | file:line |
|---|---|---|
| KMIP protocol version(s) sent (constant names and values) | Default is KMIP 1.0 (`ProtocolVersion.V10`, major 1 minor 0). Server-negotiated versions up to KMIP 1.4 (`ProtocolVersion.V14`) and 2.0 (`ProtocolVersion.V20`) supported by Cryptsoft | `com.cryptsoft.kmip.KmipMessage` constructor, `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipAttributes.java:32` |
| Is "Discover Versions" used? yes/no | no | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:413` |
| One connection per request, or a shared/pooled connection? | One connection per operation block (new TLS connection created via `try (CloseableKmip kmip = getConnection())`, no pooling; caching prevents frequent connections) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:65-70`, `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:167-195` |
| TLS protocol used by default (e.g. TLS, TLSv1.2) | `TLSv1.2,TLSv1.1,TLSv1` on Java 7+ unless overridden by `protocol` option in `dse.yaml` | `com.cryptsoft.kmip.NetworkKmipConnection` constructor, `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:80` |
| Is the server's host name checked against its certificate? yes/no | no (endpoint identification algorithm is not set by default by DSE options) | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:69-83` |
| How the keystore and truststore are loaded (which options) | Loaded via properties passed to Cryptsoft: `keystore_path` (`com.cryptsoft.kmip.keyStore`), `keystore_type` (`com.cryptsoft.kmip.keyStoreType`), `keystore_password` (`com.cryptsoft.kmip.keyStorePassword`), `truststore_path` (`com.cryptsoft.kmip.trustStore`), `truststore_type` (`com.cryptsoft.kmip.trustStoreType`), `truststore_password` (`com.cryptsoft.kmip.trustStorePassword`) | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:69-83` |
| Besides TLS client certificates, does the client send a username/password? If yes, from which options | no (DSE does not configure username/password credentials for KMIP authentication; TLS mutual authentication is used) | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:69-83` |
| Any code that behaves differently for a specific KMIP server vendor? (names) | HashiCorp Vault before 1.11 support via `experimental_custom_attributes_mode` (enables custom `x-*` attributes and fetches `KeyBlock` for metadata instead of standard KMIP attributes) | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:41-45`, `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:188-215`, `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipAttributes.java:40-50` |

### Differences in 6.8.65
no difference.

---

## C3 — Operations

### KMIP Operations Table

| KMIP operation | Method that sends it | file:line | When it happens |
|---|---|---|---|
| Query (`QueryOperations`, `QueryObjects`) | `FailoverManager.validateConnection` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:157` | Startup / host validation and every time a new connection is obtained |
| Locate | `KmipHost.getMatchingKeyIds`, `KmipHost.listAll` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:413`, `439`, `526` | When locating an existing key on cache miss / refresh, or when running `dsetool managekmip list` |
| Create | `KmipHost.createKey` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:475` | First write or key lookup when no active matching key is found on KMIP server |
| Activate | `KmipHost.activate` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:490` | Immediately after creating a new key |
| Add Attribute | `KmipHost.activate`, `KmipHost.stopKey` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:497-505`, `554`, `558` | During key activation (for custom attributes) or when expiring a key via `dsetool managekmip expirekey` (sets Protect Stop Date) |
| Get Attributes | `KmipHost.getKeyAttrs`, `KmipHost.getKey` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:646`, `673`, `725` | When retrieving attributes for key filtering, cache population, or key retrieval |
| Get | `KmipHost.createKeyAttrs`, `KmipHost.getKey` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:707`, `724` | When retrieving the raw secret key material for encryption/decryption, or fetching `KeyBlock` in custom attributes mode |
| Revoke | `RevokeKey.callRevoke` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/RevokeKey.java:138` | When running `dsetool managekmip revoke` |
| Destroy | `DestroyKey.execute` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/DestroyKey.java:52` | When running `dsetool managekmip destroy` |

### New Key Attributes Table

| Attribute | Value or how it is built | file:line |
|---|---|---|
| Cryptographic Algorithm | Enum value from cipher name (e.g. `AES`) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:461` |
| Cryptographic Length | Integer key strength in bits (e.g. 128 or 256) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:462` |
| Cryptographic Usage Mask | Integer mask combining `Encrypt` and `Decrypt` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:463` |
| Cryptographic Parameters | Block cipher mode and padding method (e.g. `CBC`, `PKCS5`) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:464` |
| Template Name (Name) | Server template name if `template_name` option is supplied | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:472` |
| `x-dse-version` | String containing DSE product version (e.g. `6.9.26`) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:466`, `KmipAttributes.java:110` |
| `x-key-namespace` | Custom attribute string containing namespace value if `key_namespace` is supplied | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:468`, `KmipAttributes.java:106` |
| `x-cryptographic-algorithm` | Custom attribute with algorithm enumeration (in custom attributes mode) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:497`, `KmipAttributes.java:116` |
| `x-cryptographic-length` | Custom attribute with integer key length (in custom attributes mode) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:498`, `KmipAttributes.java:120` |
| `x-cryptographic-usage-mask` | Custom attribute with integer usage mask (in custom attributes mode) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:499`, `KmipAttributes.java:124` |
| `x-creation-date` | Custom attribute with date timestamp (in custom attributes mode) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:500`, `KmipAttributes.java:142` |
| `x-activation-date` | Custom attribute with date timestamp (in custom attributes mode) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:501`, `KmipAttributes.java:142` |
| `x-cryptographic-parameters-cipher-mode` | Custom attribute with cipher mode enumeration (in custom attributes mode) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:503`, `KmipAttributes.java:132` |
| `x-cryptographic-parameters-padding-method` | Custom attribute with padding method enumeration (in custom attributes mode) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:505`, `KmipAttributes.java:136` |

### Key Search, Fetch, and Validation Details
1. When DSE looks for an existing key (Locate): searches by `Cryptographic Algorithm`, `Cryptographic Length`, `ObjectType = SymmetricKey`, `Cryptographic Usage Mask = Encrypt | Decrypt`, `State = Active`, `Cryptographic Parameters` (mode/padding), and optional `x-key-namespace` (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:401-410`).
2. When DSE fetches a key (Get): fetches by unique identifier (`String id`), asking for standard raw symmetric key representation (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:724-749`).
3. Is the key's length checked against `secret_key_strength`? yes, DSE validates `strength == key.strength` and `cipher.equalsIgnoreCase(key.cipher)` (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:781-793`, `902`).

### Differences in 6.8.65
no difference.

---

## C4 — Configuration

### `kmip_hosts` Configuration in `dse.yaml`

| Option | Type | Default (constant name and value) | file:line |
|---|---|---|---|
| `hosts` | `String` (comma-separated `host:port`) | `null` (defaults to port 5696 if port omitted) | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:25`, `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:62` |
| `keystore_path` | `String` | `null` | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:27` |
| `keystore_type` | `String` | `null` | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:28` |
| `keystore_password` | `String` | `null` | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:29` |
| `truststore_path` | `String` | `null` | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:31` |
| `truststore_type` | `String` | `null` | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:32` |
| `truststore_password` | `String` | `null` | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:33` |
| `timeout` | `Integer` | `null` (Cryptsoft default timeout applies) | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:34` |
| `protocol` | `String` | `null` (Cryptsoft default `TLSv1.2,TLSv1.1,TLSv1` applies) | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:35` |
| `cipher_suites` | `String` | `null` (Cryptsoft default `TLS_RSA_WITH_AES_128_CBC_SHA,SSL_RSA_WITH_3DES_EDE_CBC_SHA,TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384` applies) | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:36` |
| `password_encryption_key_name` | `String` | `null` | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:37` |
| `key_cache_millis` | `long` | `Duration.ofMinutes(5).toMillis()` (300000 ms = 5 minutes) | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:38` |
| `key_cache_update_millis` | `long` | `0L` (disabled / defaults to validity value) | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:39`, `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:1059-1068` |
| `experimental_custom_attributes_mode` | `boolean` | `false` | `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:44` |

### Table Compression Options for KMIP Key Provider Factory

| Option | Default | file:line |
|---|---|---|
| `sstable_compression` / `class` | `Encryptor` (or `EncryptingLZ4Compressor` / `EncryptingDeflateCompressor` / `EncryptingSnappyCompressor`) | `dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:124`, `dse-db/src/java/org/apache/cassandra/io/compress/Encryptor.java:25` |
| `key_provider` | `KmipKeyProviderFactory` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProviderFactory.java:30` |
| `kmip_host` | required (no default) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProviderFactory.java:34`, `44` |
| `template_name` | `null` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProviderFactory.java:35`, `47` |
| `key_namespace` | `null` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProviderFactory.java:36`, `47` |
| `cipher_algorithm` | `AES/CBC/PKCS5Padding` | `dse-db/src/java/org/apache/cassandra/io/compress/Encryptor.java:36` |
| `secret_key_strength` | `128` | `dse-db/src/java/org/apache/cassandra/io/compress/Encryptor.java:37` |
| `chunk_length_in_kb` | `64` | `dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:68` |
| `iv_length` | `16` (cipher dependent) | `dse-db/src/java/org/apache/cassandra/io/compress/Encryptor.java:38` |

### Table Compression Options Storage
When DSE stores a table's compression options (in `system_schema.tables` and in `CompressionInfo.db`):
- `key_provider` is stored as whatever string was provided in the CQL schema statement (typically `KmipKeyProviderFactory` or `com.datastax.bdp.cassandra.crypto.KmipKeyProviderFactory`) (`dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:667-675`).
- The compression compressor `class` is stored as the full class name (for instance `org.apache.cassandra.io.compress.Encryptor`) (`dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:670`).
- DSE adds `chunk_length_in_kb` and other options present in `otherOptions` map without stripping `kmip_host`, `template_name`, or `key_namespace` (`dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:667-675`).

### Differences in 6.8.65
no difference.

---

## C5 — Where the key id is stored

1. **Where DSE records which key encrypted the data:**
   DSE records the key ID in **every encrypted chunk header** in the compressed file. It does not store the key ID in `CompressionInfo.db`, schema, or system tables (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProvider.java:56-78`, `dse-db/src/java/org/apache/cassandra/io/compress/EncryptedSequentialWriter.java:70-76`).

2. **Chunk Layout Table:**

| Field | Size in bytes | Content | file:line |
|---|---|---|---|
| Header Version | 1 byte | Byte value `0` (`CURRENT_VERSION`) | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProvider.java:38`, `72` |
| Key ID Length | 4 bytes | Big-endian 32-bit integer length of key ID UTF-8 bytes | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProvider.java:73` |
| Key ID | Variable (N bytes) | UTF-8 encoded KMIP key unique identifier | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProvider.java:74` |
| IV Length | 4 bytes | Big-endian 32-bit integer initialization vector length | `dse-db/src/java/org/apache/cassandra/io/compress/Encryptor.java:186` |
| Initialization Vector (IV) | 16 bytes | Random initialization vector bytes for the chunk | `dse-db/src/java/org/apache/cassandra/io/compress/Encryptor.java:187` |
| Encrypted Payload | Variable | Encrypted chunk data (padded ciphertext) | `dse-db/src/java/org/apache/cassandra/io/compress/Encryptor.java:191` |

The same encrypted chunk layout is used across Data files (`-Data.db`), Trie/BTI primary index files (`-Rows.db`), and compressed cache files (`dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexSSTableWriter.java:108`, `dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/PartitionIndexEncryptedTest.java:162`). Statistics files (`-Statistics.db`) and Filter files (`-Filter.db`) are not compressed/encrypted.

3. **What happens when reading a chunk whose key id is missing or unknown:**
   `KmipKeyProvider.readHeader` reads the version (throws `KeyAccessException` if version is not 0), extracts the key ID string, and calls `kmipHost.getById(keyId)`. If the key ID cannot be resolved from cache or KMIP server (e.g. `ItemNotFound`), it throws `KeyAccessException("Key '<id>' not found on KMIP host '<host>'")`, failing the SSTable read/decompression operation (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProvider.java:83-96`, `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:753-756`).

4. **How DSE chooses the key for a new sstable:**
   DSE chooses an active key matching the table's cipher and key strength from the KMIP server, shared across all nodes configured with the same KMIP host and namespace. When creating/altering a table or writing a new SSTable, DSE looks up or creates the key via `KmipHost.getOrCreateByAttrs`, which queries the KMIP server via `locate` and returns the newest non-expired active key, or creates and activates a new one if none exists (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProvider.java:58`, `123-126`, `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:870-905`).

5. **Does DSE encrypt secondary index (SAI) files?**
   yes (`IndexDescriptor` builds `CompressionMetadata.encryptedOnly(compressionParams)` for SAI index components when table encryption is enabled) (`dse-db/src/java/org/apache/cassandra/index/sai/disk/format/IndexDescriptor.java:538`, `556`, `588`).

### Differences in 6.8.65
no difference.

---

## C6 — Cache, expiry, failover

1. **`key_cache_millis` caching and expiry:**
   DSE caches both:
   - Key attributes lookup (mapping `AttrCacheKey` of cipher, strength, and options to `Key`) in `attrCache` (used during encryption/write operations).
   - Key ID lookup (mapping key ID `String` to `Key`) in `idCache` (used during decryption/read operations).
   When `key_cache_millis` expires, Caffeine expires the entry (`expireAfterWrite`). The next request triggers a synchronous or asynchronous reload from the KMIP server (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:347-358`, `944-986`, `1003-1045`).

2. **`dsetool managekmip expirekey` behavior:**
   `dsetool managekmip expirekey` adds/sets the `Protect Stop Date` attribute on the KMIP server (and `x-stop-date` in custom attributes mode) for the given key ID (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:548-563`, `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/ExpireKey.java:61`).
   Before encrypting with a key, DSE filters located keys and rejects any key whose `protectStopDate` is non-null and before the current time (`input.protectStopDate == null || !input.protectStopDate.before(now)`), triggering the generation of a new key for subsequent writes while allowing existing data to be decrypted (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:574-581`).

3. **Multi-host failover and failure semantics:**
   Hosts in a group are tried in **first alive** order starting from index 0. On connection failure, `activeHost` is incremented to try the next host in the list (`activeHost = (activeHost + 1) % hosts.size()`) (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:172-188`).
   - At startup: `FailoverManager.validateConnections` validates each configured host. If all hosts fail, startup throws `ConfigurationException("Unable to connect to any configured KMIP hosts: <errors>")` (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:106-125`).
   - When writing: If all hosts are down and the active key is not cached or expired, write throws `KeyAccessException` / `KeyGenerationException` (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:850-864`).
   - When reading with cached key: read succeeds from local memory cache without contacting KMIP server (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:916`).
   - When reading without cached key: read attempts connection; if all hosts are down, it throws `KeyAccessException` (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:918-926`).

4. **Startup failure when KMIP group is unreachable:**
   yes, DSE fails to start when a configured KMIP host group is unreachable (`FailoverManager.validateConnections` throws `ConfigurationException`). This check cannot be disabled via configuration when KMIP hosts are defined (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:124`, `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHosts.java:79`).

### Differences in 6.8.65
no difference.

---

## C7 — System keys, commit log, hints

1. **`dsetool createsystemkey` with KMIP:**
   - Creates a symmetric key with the specified cipher algorithm and strength on the KMIP server (`KmipSystemKey.createKey` calls `KmipHost.createKey`) (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipSystemKey.java:91-103`).
   - Writes nothing to the local file system; returns and prints the key identifier as a KMIP URL: `kmip://<kmip_host>/<key_id>` (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipSystemKey.java:75`).

2. **Commit log, hints, batchlog, and paxos encryption with KMIP:**
   - When `system_info_encryption` is enabled with `key_provider: KmipKeyProviderFactory` (or `com.datastax.bdp.cassandra.crypto.KmipKeyProviderFactory`), DSE configures `kmip_host` from `system_info_encryption.kmip_host` (`dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:386-388`, `dse-db/src/java/org/apache/cassandra/config/SystemTableEncryptionOptions.java:32-35`).
   - For system tables (`system.batches`, `system.paxos`), DSE builds `CompressionParams.forSystemTables()` using `EncryptingLZ4Compressor` with `KmipKeyProviderFactory` and the specified `kmip_host` (`dse-db/src/java/org/apache/cassandra/schema/CompressionParams.java:161-177`).
   - For commit logs and hints: commit logs and hints descriptors use `EncryptionHeader` / `HintsDescriptor` encryption parameters; when using `system_info_encryption` with KMIP, the key is obtained from `KmipKeyProvider` or `KmipSystemKey`, and the key ID / header is serialized within the file header (`dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLog.java:576`, `dse-db/src/java/org/apache/cassandra/hints/HintsDescriptor.java:315`).

3. **`config_encryption_key_name: kmip://...` handling:**
   The URL is parsed by `KmipSystemKey.parseHostAndId`, extracting `<kmip_host>` and `<key_id>`. It retrieves the host from `KmipHosts.getHost(host)` and fetches the decryption secret key by ID via `KmipHost.getById(keyId)` to decrypt sensitive configuration options such as keystore passwords (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipSystemKey.java:105-156`, `dse-core/src/main/java/com/datastax/bdp/config/KmipHostOptions.java:112-129`).

### Differences in 6.8.65
no difference.

---

## C8 — Messages

### Operator Messages Table

| Situation | Level | Logger class | Text with `<x>` | file:line |
|---|---|---|---|---|
| KMIP host key cache initialization | `INFO` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | `Initializing KMIP host '<x>' key_cache with validity period=<x>ms, update interval=<x>ms<x>` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:351` |
| KMIP host connected successfully | `INFO` | `com.datastax.bdp.cassandra.crypto.kmip.FailoverManager` | `Successfully connected to KMIP host: <x>` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:114` |
| KMIP host connection failure during validation | `WARN` | `com.datastax.bdp.cassandra.crypto.kmip.FailoverManager` | `Unable to connect to KMIP host: <x>` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:120` |
| Active host connection failure during failover | `WARN` | `com.datastax.bdp.cassandra.crypto.kmip.FailoverManager` | `Unable to connect to active host: <x>` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:183` |
| All hosts unreachable exception | `ERROR` / `IOException` | `com.datastax.bdp.cassandra.crypto.kmip.FailoverManager` | `Unable to connect to any configured KMIP host <x>` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:189` |
| Startup validation failed for all hosts | `ERROR` / `ConfigurationException` | `com.datastax.bdp.cassandra.crypto.kmip.FailoverManager` | `Unable to connect to any configured KMIP hosts: <x>` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/FailoverManager.java:124` |
| Key not found on KMIP host | `WARN` / `KeyAccessException` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | `Key '<x>' not found on KMIP host '<x>'` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:755` |
| KMIP server error / unsupported settings during key fetch | `WARN` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | `KMIP host '<x>' returned an error. Key settings may not be supported.` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:760` |
| Error contacting KMIP host during key fetch | `WARN` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | `Error contacting KMIP host '<x>'.` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:767` |
| Unexpected error getting key on KMIP host | `WARN` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | `Unexpected error getting key '<x>' on KMIP host '<x>'.` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:773` |
| Unsupported key settings during key creation | `WARN` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | `KMIP host '<x>' returned an error. Key settings may not be supported (cipher <x>, strength <x>).` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:887` |
| Error contacting KMIP host during key creation | `WARN` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | `Error contacting KMIP host '<x>'.` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:892` |
| Unexpected error creating key on KMIP host | `WARN` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | `Unexpected error creating key '<x>' on KMIP host '<x>'.` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:897` |
| Key identifier length exceeds maximum | `ERROR` / `RuntimeException` | `com.datastax.bdp.cassandra.crypto.KmipKeyProvider` | `Key identifier length <x> exceeds maximum <x>. If this is not a production deployment, the maximum key identifier length can be adjusted using the property <x>. Beware that changing the value of this property will make primary index files unreadable and require a scrub of all encrypted sstables.` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProvider.java:64-70` |
| Unknown KMIP chunk header version | `ERROR` / `KeyAccessException` | `com.datastax.bdp.cassandra.crypto.KmipKeyProvider` | `Unknown kmip header version <x>` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/KmipKeyProvider.java:86` |
| Decrypting passwords for KMIP host | `INFO` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHosts` | `Decrypting passwords for KMIP host <x> with local system key <x>` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHosts.java:61` |
| Invalid cache validity period | `WARN` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | `KMIP host '<x>' key_cache is configured with a validity of <x> ms, disabling cache - this will result in a performance degradation!` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:1051` |
| Invalid cache update interval | `WARN` | `com.datastax.bdp.cassandra.crypto.kmip.KmipHost` | `KMIP host '<x>' key_cache is configured with an updateInterval of <x> ms, defaulting to use validity value of <x>` | `dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/KmipHost.java:1065` |

### Output Format of `dsetool managekmip list`
Columns printed:
`ID`, `Name`, `Cipher`, `State`, `Activation Date`, `Creation Date`, `Protect Stop Date`, `Namespace` (`dse-core/src/main/java/com/datastax/bdp/cassandra/crypto/kmip/cli/ListKeys.java:149`).

### Differences in 6.8.65
no difference.

---

## C9 — Tests

1. **Embedded / Fake KMIP server:**
   DSE does **not** contain an embedded/fake KMIP server implementation in its codebase. Instead, tests connect to a live external KMIP server configured via the `TEST_KMIP_HOST` environment variable:
   - Public Cryptsoft interoperability server (`kmip-interop1.cryptsoft.com:5696`, host alias `cryptsoft_interop`).
   - Lab HashiCorp Vault server (`kmip-vault.aws.dsinternal.org:5696`, host alias `vault`, default).
   Keystores and truststores for connecting to the test server are located in `test/conf/kmip/keys/keystore.jks` and `test/conf/kmip/keys/truststore.jks` (`dse-core/src/test/java/com/datastax/bdp/cassandra/crypto/kmip/AbstractKmipTest.java:38-76`).

2. **DSE KMIP Test Classes:**
   - `com.datastax.bdp.backups.EncryptedTablesBackupRestoreTest`
   - `com.datastax.bdp.cassandra.crypto.KmipKeyProviderFactoryTest`
   - `com.datastax.bdp.cassandra.crypto.KmipKeyProviderTest`
   - `com.datastax.bdp.cassandra.crypto.KmipSystemKeyTest`
   - `com.datastax.bdp.cassandra.crypto.KmipTestSuite`
   - `com.datastax.bdp.cassandra.crypto.kmip.AbstractKmipTest`
   - `com.datastax.bdp.cassandra.crypto.kmip.CacheConfigTest`
   - `com.datastax.bdp.cassandra.crypto.kmip.DseWithEncryptedPasswordsKmipHostTest`
   - `com.datastax.bdp.cassandra.crypto.kmip.KmipCustomAttributesHostTest`
   - `com.datastax.bdp.cassandra.crypto.kmip.KmipHostTest`
   - `com.datastax.bdp.cassandra.crypto.kmip.KmipHostWithEncryptedPasswordsTest`
   - `com.datastax.bdp.cassandra.crypto.kmip.KmipHostsTest`
   - `com.datastax.bdp.cassandra.crypto.kmip.KmipNamespaceTest`
   - `com.datastax.bdp.cassandra.crypto.kmip.cli.ListKeysTest`
   - `com.datastax.bdp.cassandra.crypto.kmip.cli.RevokeKeyTest`
   - `com.datastax.bdp.config.unit.DseConfigPropertiesTest`
   - `com.datastax.bdp.config.unit.SystemTableEncryptionConfigTest`
   - `org.apache.cassandra.config.DatabaseDescriptorTest`

### Differences in 6.8.65
no difference.
