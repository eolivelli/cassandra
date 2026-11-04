/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.io.sstable;

import java.io.File;
import java.io.IOError;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.regex.Pattern;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Splitter;

import org.apache.cassandra.config.PropertyConfiguration;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.metadata.IMetadataSerializer;
import org.apache.cassandra.io.sstable.metadata.MetadataSerializer;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.io.sstable.Component.separator;

/**
 * A SSTable is described by the keyspace and column family it contains data
 * for, a generation (where higher generations contain more recent data) and
 * an alphabetic version string.
 *
 * A descriptor can be marked as temporary, which influences generated filenames.
 */
public class Descriptor
{
    private final static String LEGACY_TMP_REGEX_STR = "^((.*)\\-(.*)\\-)?tmp(link)?\\-((?:l|k).)\\-(\\d)*\\-(.*)$";
    private final static Pattern LEGACY_TMP_REGEX = Pattern.compile(LEGACY_TMP_REGEX_STR);

    public static String TMP_EXT = ".tmp";

    private static final Splitter filenameSplitter = Splitter.on('-');

    /**
     * Sentinel value for {@link #generation} when the sstable's generation is not a plain DSE-native
     * sequential integer (e.g. a CNDB/converged-Cassandra ULID-based identifier - see DSP-25246). Such
     * sstables are only supported in a read-only capacity; do not use this value for ordering, allocation
     * of new generations, or any other numeric purpose.
     */
    public static final int NON_NUMERIC_GENERATION = -1;

    /**
     * When true, allows read-only opening of converged-Cassandra (CNDB) sstables - i.e. trie-index
     * format versions ca/cb/cc, which use a non-numeric (e.g. ULID) generation identifier instead of
     * DSE's native sequential integer - see DSP-25246 ("Support bulk-loading AstraDB/CNDB sstable
     * dumps into DSE-6.9 via sstableloader"), which builds on the format-compatibility work from
     * CNDB-6318 and CNDB-9360.
     * <p>
     * This must only be set by standalone client-side tools (currently: sstableloader, via
     * {@code BulkLoader}) that need to bulk-load CNDB-origin sstables into a DSE cluster. It must
     * never be set on a running server node: CNDB sstables are only supported in a strictly
     * read-only capacity for this narrow tool-side use case, and server-side code paths (compaction,
     * repair, nodetool scrub/verify/upgradesstables, the 3.0-upgrade {@code SSTableHeaderFix} scan,
     * etc.) have not been validated against them and may misbehave or corrupt data if they encounter
     * one. When this property is unset (the default), Descriptor/version-compatibility parsing behaves
     * identically to a vanilla, unpatched build - CNDB sstables are rejected exactly as before.
     * <p>
     * The effective value is cached in {@link #cndbSstableReadOnlyToolModeEnabled} at
     * {@code Descriptor}'s class-initialization time, so it must be set (if at all) before this class is
     * first used. In practice this is guaranteed by {@code BulkLoader}: it sets the property in its own
     * static initializer, which - because {@code main()} lives in that same class - always runs before
     * any bulk-load logic touches {@code Descriptor}. Unit tests can instead use
     * {@link #setCndbSstableReadOnlyToolModeEnabledForTesting} to override the cached value directly.
     */
    public static final String CNDB_SSTABLE_READ_ONLY_TOOL_PROPERTY = "dse.cndb_sstable_read_only_tool";

    /**
     * Cached value of {@link #CNDB_SSTABLE_READ_ONLY_TOOL_PROPERTY} - see the caching note on its javadoc.
     * <p>
     * Deliberately not {@code final}: {@link #setCndbSstableReadOnlyToolModeEnabledForTesting} allows unit
     * tests to override it directly, without needing to fork a dedicated JVM with the system property set
     * at launch (the only way to influence this value in production - see {@code BulkLoader}). Production
     * code must never call that setter; it exists solely for test coverage of the gated code paths.
     */
    private static boolean cndbSstableReadOnlyToolModeEnabled =
        PropertyConfiguration.getBoolean(CNDB_SSTABLE_READ_ONLY_TOOL_PROPERTY, false,
                                         "Allow read-only opening of converged-Cassandra (CNDB) sstables " +
                                         "(ca/cb/cc format) - see DSP-25246. Client-side tools only, " +
                                         "never set on a server node.");

    /**
     * @return whether {@link #CNDB_SSTABLE_READ_ONLY_TOOL_PROPERTY} is enabled - see its javadoc. Used by both
     * this class (to accept a non-numeric generation) and {@code TrieIndexFormat} (to accept the ca/cb/cc
     * version strings), so it's exposed here rather than duplicated.
     */
    public static boolean isCndbSstableReadOnlyToolModeEnabled()
    {
        return cndbSstableReadOnlyToolModeEnabled;
    }

    /**
     * Test-only override for {@link #isCndbSstableReadOnlyToolModeEnabled()}. Lets unit tests exercise the
     * gated non-numeric-generation parsing in this class and the gated ca/cb/cc handling in
     * {@code TrieIndexFormat} directly, in-process, without needing a dedicated forked JVM with
     * {@link #CNDB_SSTABLE_READ_ONLY_TOOL_PROPERTY} set at launch (how {@code BulkLoader} does it for real).
     * <p>
     * Callers are responsible for restoring the previous value (e.g. in a {@code finally} block or JUnit
     * {@code @After}) once done, since this is process/JVM-wide mutable state that otherwise leaks into
     * any other test sharing the same test JVM.
     */
    @VisibleForTesting
    public static void setCndbSstableReadOnlyToolModeEnabledForTesting(boolean enabled)
    {
        cndbSstableReadOnlyToolModeEnabled = enabled;
    }

    /** canonicalized path to the directory where SSTable resides */
    public final File directory;
    /** version has the following format: <code>[a-z]+</code> */
    public final Version version;
    public final String ksname;
    public final String cfname;
    /** positive : sstable generation denotes sequential progress through time, so max(generation) -> latest.
     *  Set to {@link #NON_NUMERIC_GENERATION} for sstables whose generation isn't a plain integer (see
     *  {@link #generationToken}). **/
    public final int generation;
    /**
     * The raw generation token as found in (or written to) the filename. For DSE-native sstables this is
     * simply {@code String.valueOf(generation)}. For CNDB/converged-Cassandra sstables opened read-only
     * (see DSP-25246), this preserves the original opaque identifier (e.g. a ULID) so component files can
     * still be located and the descriptor remains stable and unique.
     */
    public final String generationToken;
    public final SSTableFormat.Type formatType;
    private final int hashCode;
    private final String baseFilename;
    private final String filenamePart;
    private final EnumMap<Component.Type, File> filenames = new EnumMap<>(Component.Type.class);
    private final ConcurrentMap<Component, File> componentFileMap;

    /**
     * A descriptor that assumes CURRENT_VERSION.
     */
    @VisibleForTesting
    public Descriptor(File directory, String ksname, String cfname, int generation)
    {
        this(SSTableFormat.Type.current().info.getLatestVersion(), directory, ksname, cfname, generation, SSTableFormat.Type.current());
    }

    /**
     * Constructor for sstable writers only.
     */
    public Descriptor(File directory, String ksname, String cfname, int generation, SSTableFormat.Type formatType)
    {
        this(formatType.info.getLatestVersion(), directory, ksname, cfname, generation, formatType);
    }

    public Descriptor(Version version, File directory, String ksname, String cfname, int generation, SSTableFormat.Type formatType)
    {
        this(version, directory, ksname, cfname, requireNonNegative(generation), String.valueOf(generation), formatType);
    }

    private static int requireNonNegative(int generation)
    {
        assert generation >= 0;
        return generation;
    }

    /**
     * Constructor for descriptors parsed from sstable filenames whose generation is not necessarily a plain
     * DSE-native sequential integer (e.g. a CNDB/converged-Cassandra ULID-based identifier - see DSP-25246).
     * {@code generationToken} is the raw, opaque generation string as it appears in the filename;
     * {@link #generation} is set to {@link #NON_NUMERIC_GENERATION} when it cannot be parsed as an integer.
     * <p>
     * Package-visible (rather than private) so other code in this package that needs to re-derive a
     * {@code Descriptor} from an existing one (e.g. {@code SSTableLoader}'s backup-directory handling)
     * can preserve a non-numeric generation - going through the {@code int generation} constructor
     * instead would fail its {@code generation >= 0} assertion for CNDB sstables.
     */
    Descriptor(Version version, File directory, String ksname, String cfname, String generationToken, SSTableFormat.Type formatType)
    {
        this(version, directory, ksname, cfname, parseGenerationOrSentinel(generationToken), generationToken, formatType);
    }

    private static int parseGenerationOrSentinel(String generationToken)
    {
        try
        {
            return Integer.parseInt(generationToken);
        }
        catch (NumberFormatException e)
        {
            return NON_NUMERIC_GENERATION;
        }
    }

    private Descriptor(Version version, File directory, String ksname, String cfname, int generation, String generationToken, SSTableFormat.Type formatType)
    {
        assert version != null && directory != null && ksname != null && cfname != null && formatType.info.getLatestVersion().getClass().equals(version.getClass());
        assert generationToken != null && !generationToken.isEmpty();

        this.version = version;
        try
        {
            this.directory = directory.getCanonicalFile();
        }
        catch (IOException e)
        {
            throw new IOError(e);
        }
        this.ksname = ksname;
        this.cfname = cfname;
        this.generation = generation;
        this.generationToken = generationToken;
        this.formatType = formatType;

        hashCode = Objects.hash(version, this.directory, generationToken, ksname, cfname, formatType);

        filenamePart = version.toString() + separator + generationToken + separator + formatType.name;
        baseFilename = directory.toString() + File.separatorChar + filenamePart;
        // memozile the component file names for component types that do not have varying names
        for (Component.Type componentType : Component.Type.values())
            if (componentType.simple)
                filenames.put(componentType, new File(baseFilename + separator + componentType.repr));

        componentFileMap = new ConcurrentHashMap<>();
    }

    public File tmpFilenameFor(Component component)
    {
        return new File(filenameFor(component).getPath() + TMP_EXT);
    }

    public File filenameFor(Component component)
    {
        Component.Type type = component.type;
        return type.simple
               ? filenames.get(type)
               : new File(baseFilename + separator + component.name);
    }

    public File fileFor(Component component)
    {
        return componentFileMap.computeIfAbsent(component, c -> component.getFile(baseFilename));
    }

    public String baseFilename()
    {
        return baseFilename;
    }

    public String filenamePart()
    {
        return filenamePart;
    }

    public String relativeFilenameFor(Component component)
    {
        final StringBuilder buff = new StringBuilder();
        if (Directories.isSecondaryIndexFolder(directory))
        {
            buff.append(directory.getName()).append(separator);
        }

        return buff.append(filenamePart).append(separator).append(component.name()).toString();
    }

    public SSTableFormat getFormat()
    {
        return formatType.info;
    }

    public SSTableFormat.Type getFormatType()
    {
        return formatType;
    }

    /** Return any temporary files found in the directory */
    public List<File> getTemporaryFiles()
    {
        File[] tmpFiles = directory.listFiles((dir, name) ->
                                              name.endsWith(Descriptor.TMP_EXT));

        List<File> ret = new ArrayList<>(tmpFiles.length);
        Collections.addAll(ret, tmpFiles);
        return ret;
    }

    public static boolean isValidFile(File file)
    {
        String filename = file.getName();
        return file.isFile() && filename.endsWith(".db") && !LEGACY_TMP_REGEX.matcher(filename).matches();
    }

    /**
     * Parse a sstable filename into a Descriptor.
     * <p>
     * This is a shortcut for {@code fromFilename(new File(filename))}.
     *
     * @param filename the filename to a sstable component.
     * @return the descriptor for the parsed file.
     *
     * @throws IllegalArgumentException if the provided {@code file} does point to a valid sstable filename. This could
     * mean either that the filename doesn't look like a sstable file, or that it is for an old and unsupported
     * versions.
     */
    public static Descriptor fromFilename(String filename)
    {
        return fromFilename(new File(filename));
    }

    /**
     * Parse a sstable filename into a Descriptor.
     * <p>
     * SSTables files are all located within subdirectories of the form {@code <keyspace>/<table>/}. Normal sstables are
     * are directly within that subdirectory structure while 2ndary index, backups and snapshot are each inside an
     * additional subdirectory. The file themselves have the form:
     *   {@code <version>-<gen>-<format>-<component>}.
     * <p>
     * Note that this method will only sucessfully parse sstable files of supported versions.
     *
     * @param file the {@code File} object for the filename to parse.
     * @return the descriptor for the parsed file.
     *
     * @throws IllegalArgumentException if the provided {@code file} does point to a valid sstable filename. This could
     * mean either that the filename doesn't look like a sstable file, or that it is for an old and unsupported
     * versions.
     */
    public static Descriptor fromFilename(File file)
    {
        return fromFilenameWithComponent(file).left;
    }

    public static Component componentFromFilename(File file)
    {
        String name = file.getName();
        List<String> tokens = filenameTokens(name);

        return Component.parse(tokens.get(3));
    }

    /**
     * Parse a sstable filename, extracting both the {@code Descriptor} and {@code Component} part.
     *
     * @param file the {@code File} object for the filename to parse.
     * @return a pair of the descriptor and component corresponding to the provided {@code file}.
     *
     * @throws IllegalArgumentException if the provided {@code file} does point to a valid sstable filename. This could
     * mean either that the filename doesn't look like a sstable file, or that it is for an old and unsupported
     * versions.
     */
    public static Pair<Descriptor, Component> fromFilenameWithComponent(File file)
    {
        // We need to extract the keyspace and table names from the parent directories, so make sure we deal with the
        // absolute path.
        if (!file.isAbsolute())
            file = file.getAbsoluteFile();

        String name = file.getName();
        List<String> tokens = filenameTokens(name);

        String versionString = tokens.get(0);

        // The generation is normally a plain DSE-native sequential integer, but CNDB/converged-Cassandra
        // sstables (read-only support, see DSP-25246) use a non-numeric (e.g. ULID) unique identifier
        // instead. Accepting a non-numeric token is gated behind CNDB_SSTABLE_READ_ONLY_TOOL_PROPERTY: when unset
        // (the default, e.g. on a server node), behavior is byte-for-byte identical to a vanilla build -
        // a non-numeric generation is rejected immediately, exactly as before.
        String generationToken = tokens.get(1);
        if (generationToken.isEmpty())
            throw invalidSSTable(name, "the 'generation' part of the name is empty");
        if (!isCndbSstableReadOnlyToolModeEnabled())
        {
            try
            {
                Integer.parseInt(generationToken);
            }
            catch (NumberFormatException e)
            {
                throw invalidSSTable(name, "the 'generation' part of the name doesn't parse as a number");
            }
        }

        String formatString = tokens.get(2);
        SSTableFormat.Type format;
        try
        {
            format = SSTableFormat.Type.validate(formatString);
        }
        catch (IllegalArgumentException e)
        {
            throw invalidSSTable(name, "unknown 'format' part (%s)", formatString);
        }
        if (!format.validateVersion(versionString))
            throw invalidSSTable(name, "invalid version %s", versionString);

        Component component = Component.parse(tokens.get(3));

        Version version = format.info.getVersion(versionString);
        if (!version.isCompatible())
            throw invalidSSTable(name, "incompatible sstable version (%s); you should have run upgradesstables before upgrading", versionString);

        File directory = parentOf(name, file);
        File tableDir = directory;

        // Check if it's a 2ndary index directory (not that it doesn't exclude it to be also a backup or snapshot)
        String indexName = "";
        if (tableDir.getName().startsWith(Directories.SECONDARY_INDEX_NAME_SEPARATOR))
        {
            indexName = tableDir.getName();
            tableDir = parentOf(name, tableDir);
        }

        // Then it can be a backup or a snapshot
        if (tableDir.getName().equals(Directories.BACKUPS_SUBDIR))
            tableDir = tableDir.getParentFile();
        else if (parentOf(name, tableDir).getName().equals(Directories.SNAPSHOT_SUBDIR))
            tableDir = parentOf(name, parentOf(name, tableDir));

        String table = tableDir.getName().split("-")[0] + indexName;
        String keyspace = parentOf(name, tableDir).getName();

        return Pair.create(new Descriptor(version, directory, keyspace, table, generationToken, format), component);
    }

    public static boolean validFilename(String name)
    {
        try
        {
            List<String> tokens = filenameTokens(name);

            String versionString = tokens.get(0);

            if (tokens.get(1).isEmpty())
                return false;
            if (!isCndbSstableReadOnlyToolModeEnabled())
                Integer.parseInt(tokens.get(1));

            String formatString = tokens.get(2);
            SSTableFormat.Type format = SSTableFormat.Type.validate(formatString);
            if (!format.validateVersion(versionString))
                return false;

            Component.parse(tokens.get(3));
        }
        catch (Exception e)
        {
            return false;
        }

        return true;
    }

    private static List<String> filenameTokens(String name)
    {
        List<String> tokens = filenameSplitter.splitToList(name);
        int size = tokens.size();

        if (size != 4)
        {
            // This is an invalid sstable file for this version. But to provide a more helpful error message, we detect
            // old format sstable, which had the format:
            //   <keyspace>-<table>-(tmp-)?<version>-<gen>-<component>
            // Note that we assume it's an old format sstable if it has the right number of tokens: this is not perfect
            // but we're just trying to be helpful, not perfect.
            if (LEGACY_TMP_REGEX.matcher(name).matches())
                throw new IllegalArgumentException(String.format("%s is of version %s which is now unsupported and cannot be read.",
                                                                 name,
                                                                 tokens.get(size - 3)));
            throw new IllegalArgumentException(String.format("Invalid sstable file %s: the name doesn't look like a supported sstable file name", name));
        }
        return tokens;
    }

    private static File parentOf(String name, File file)
    {
        File parent = file.getParentFile();
        if (parent == null)
            throw invalidSSTable(name, "cannot extract keyspace and table name; make sure the sstable is in the proper sub-directories");
        return parent;
    }

    private static IllegalArgumentException invalidSSTable(String name, String msgFormat, Object... parameters)
    {
        throw new IllegalArgumentException(String.format("Invalid sstable file " + name + ": " + msgFormat, parameters));
    }

    public IMetadataSerializer getMetadataSerializer()
    {
        return new MetadataSerializer();
    }

    /**
     * @return true if the current Cassandra version can read the given sstable version
     */
    public boolean isCompatible()
    {
        return version.isCompatible();
    }

    @Override
    public String toString()
    {
        return baseFilename();
    }

    @Override
    public boolean equals(Object o)
    {
        if (o == this)
            return true;
        if (!(o instanceof Descriptor))
            return false;
        Descriptor that = (Descriptor)o;
        return that.directory.equals(this.directory)
                       && that.generationToken.equals(this.generationToken)
                       && that.ksname.equals(this.ksname)
                       && that.cfname.equals(this.cfname)
                       && that.formatType == this.formatType;
    }

    @Override
    public int hashCode()
    {
        return hashCode;
    }
}
