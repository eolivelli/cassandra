/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package org.apache.cassandra.tools;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.collect.Maps;
import com.google.common.util.concurrent.RateLimiter;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.CommandLineParser;
import org.apache.commons.cli.GnuParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.ParseException;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.ConfigurationLoader;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.Regrader;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.exceptions.CassandraException;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.ValidationMetadata;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.SchemaManager;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.JavaVersionDependent;
import org.apache.cassandra.utils.OutputHandler;

import static org.apache.cassandra.tools.BulkLoader.CmdLineOptions;

public abstract class StandaloneRegrader
{
    static
    {
        JavaVersionDependent.preventIllegalAccessWarnings();
    }

    private static final String BACKUPS_OPTION = "backups";
    private static final String DEBUG_OPTION  = "debug";
    private static final String HELP_OPTION  = "help";
    private static final String KEEP_SOURCE = "keep-source";
    private static final String OUTPUT_DIR = "output-dir";
    private static final String THROUGHPUT = "throughput";
    private static final String KEEP_GENERATION = "keep-generation";
    private static final String SSTABLE_FILES = "sstable-files";
    private static final String SCHEMA = "schema";
    private static final String TEMP_STORAGE = "temp-storage";

    static Options init(String[] args, String toolname)
    {
        Options options = Options.parseArgs(args, toolname);

        // DB-2951 adds the new option --schema that allows users to specify a DDL CQL file to define/describe
        // the table for the sstables being upgraded/downgraded. Since DB-2951 is introduced in a DSE 6.0+6.7 patch
        // release, the only viable (i.e. non-super-intrusive) way to use the table DDL in a CQL file is to use an
        // initially empty "scratch" directory that is used to hold the system + system_schema keyspaces, so the
        // statement implementations (like CreateTableStatement) can be executed.
        // Unfortunately, this requires some more ugly changes (see below).

        if (options.tempStorageDir != null)
        {
            // When (one or more) schema DDL CQL files need to be loaded, we have to do some really dirty tricks
            // to allow DDL changes:
            // - the storage directories in DatabaseDescriptor/Config need to point to "scratch" directories, which
            //   will contain commit-log and data sstables for the schema tables.
            // - Gossiper needs to know about the config (due to callbacks from schema-migration due to the way DDLs are applied)

            // Once we have DB-2296, we can get rid of the ugly changes and implement it using the approach
            // described here: https://datastax.jira.com/browse/DB-2951?focusedCommentId=331815&page=com.atlassian.jira.plugin.system.issuetabpanels:comment-tabpanel#comment-331815
            // I.e. update the schema-altering statement implementation classes to take and return a 'Keyspaces'
            // instance that can then be used directly without having to mess around with directories, DatabaseDescriptor,
            // Tracker, ColumnFamilyStore, Gossiper.

            RegraderConfigurationLoader.options = options;
            System.setProperty(ConfigurationLoader.CONFIG_LOADER_KEY, RegraderConfigurationLoader.class.getName());

            try
            {
                Files.createDirectories(options.tempStorageDir);
            }
            catch (IOException e)
            {
                System.err.println(String.format("Failed to create directory %s specified via %s: %s",
                                                 options.tempStorageDir,
                                                 TEMP_STORAGE,
                                                 e.getMessage()));
                if (options.debug)
                    e.printStackTrace(System.err);
                System.exit(1);
            }

            // Delete the temp-storage scratch directory on shutdown
            Runtime.getRuntime().addShutdownHook(new Thread(() -> FileUtils.deleteRecursive(options.tempStorageDir.toFile())));

            Util.initDatabaseDescriptor();

            // all the ugly stuff that's needed to make DDL statements work :(
            Util.setupForSchemaModification();
        }
        else
        {
            Util.initDatabaseDescriptor();
        }

        return options;
    }

    public static void run(Options options, Version targetVersion, OperationType operationType)
    {
        try
        {
            File outputDirectory = null;
            if (options.outputDir != null)
            {
                outputDirectory = new File(options.outputDir);

                if (!outputDirectory.exists() && !outputDirectory.mkdirs())
                    throw new IllegalArgumentException(outputDirectory + " doesn't exist.");

                if (!outputDirectory.canWrite())
                    throw new IllegalArgumentException(outputDirectory + " is not writable.");
            }

            if (options.schemaFiles.isEmpty())
            {
                // load keyspace descriptions.
                SchemaManager.instance.loadFromDisk(false);
            }
            else
            {
                executeSchemaFiles(options);
            }

            TableMetadataRef tableMetadataRef = SchemaManager.instance.getTableMetadataRef(options.keyspace, options.table);
            if (tableMetadataRef == null)
                throw new IllegalArgumentException(String.format("Unknown keyspace/table %s.%s",
                        options.keyspace,
                        options.table));

            Keyspace keyspace = Keyspace.openWithoutSSTables(options.keyspace);
            ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(options.table);

            OutputHandler handler = new OutputHandler.SystemOutput(false, options.debug);

            Collection<Map.Entry<Descriptor, Set<Component>>> descriptorsAndComponents = collectDescriptors(options, cfs);

            Collection<SSTableReader> readers = new ArrayList<>();

            // Regrade sstables
            for (Map.Entry<Descriptor, Set<Component>> entry : descriptorsAndComponents)
            {
                Set<Component> components = entry.getValue();
                if (!components.contains(Component.DATA))
                    continue;

                try
                {
                    ValidationMetadata validationMetadata = (ValidationMetadata) entry.getKey()
                                                                                      .getMetadataSerializer()
                                                                                      .deserialize(entry.getKey(), MetadataType.VALIDATION);
                    if (!validationMetadata.partitioner.equals(tableMetadataRef.get().partitioner.getClass().getName()))
                    {
                        System.err.println(String.format("Error Loading %s: sstable uses partitioner '%s', which is incompatible to '%s'",
                                                         entry.getKey(),
                                                         validationMetadata.partitioner,
                                                         tableMetadataRef.get().partitioner.getClass().getName()));
                        System.exit(1);
                    }

                    SSTableReader sstable = SSTableReader.openNoValidation(entry.getKey(), components, cfs);
                    if (sstable.descriptor.version.equals(targetVersion))
                    {
                        sstable.selfRef().release();
                        continue;
                    }
                    readers.add(sstable);
                }
                catch (Exception e)
                {
                    JVMStabilityInspector.inspectThrowable(e);
                    System.err.println(String.format("Error Loading %s: %s", entry.getKey(), e.getMessage()));
                    if (options.debug)
                        e.printStackTrace(System.err);
                    System.exit(1);
                }
            }

            int numSSTables = readers.size();
            handler.output("Found " + numSSTables + " sstables to rewrite.");

            for (SSTableReader sstable : readers)
            {
                try (LifecycleTransaction txn = LifecycleTransaction.offline(operationType, sstable))
                {
                    Regrader regrader = outputDirectory == null ?
                                        new Regrader(cfs, txn, handler, targetVersion) :
                                        Regrader.createOfflineRegrader(cfs, txn, handler, targetVersion,
                                                                       outputDirectory, RateLimiter.create(options.throughput));

                    regrader.regrade(options.keepSource, options.keepGeneration);
                }
                catch (Exception e)
                {
                    System.err.println(String.format("Error rewriting %s: %s", sstable, e.getMessage()));
                    if (options.debug)
                        e.printStackTrace(System.err);
                    System.exit(1);
                }
                finally
                {
                    // we should have released this through commit of the LifecycleTransaction,
                    // but in case the upgrade failed (or something else went wrong) make sure we don't retain a reference
                    sstable.selfRef().ensureReleased();
                }
            }
            CompactionManager.instance.finishCompactionsAndShutdown(5, TimeUnit.MINUTES);
            LifecycleTransaction.waitForDeletions();
            System.exit(0);
        }
        catch (Exception e)
        {
            System.err.println(e.getMessage());
            if (options.debug)
                e.printStackTrace(System.err);
            System.exit(1);
        }
    }

    private static void executeSchemaFiles(Options options) throws IOException
    {
        if (options.schemaFiles.isEmpty())
            return;

        if (SchemaManager.instance.getKeyspaceMetadata(options.keyspace) == null)
        {
            System.out.printf("Created keyspace %s%n", options.keyspace);
            SchemaManager.instance.load(KeyspaceMetadata.create(options.keyspace, KeyspaceParams.simple(1), Tables.none()));
            Keyspace.open(options.keyspace);
        }

        List<CQLStatement.Raw> statements = new ArrayList<>();
        for (Path schemaFile : options.schemaFiles)
        {
            System.out.printf("Applying schema CQL file %s...%n", schemaFile);
            String contents = new String(Files.readAllBytes(schemaFile));
            try
            {
                List<CQLStatement.Raw> fileStatements = QueryProcessor.parseCQLScript(contents, "contents of " + schemaFile);
                System.out.printf("Loaded %d statements from %s%n", fileStatements.size(), schemaFile);
                statements.addAll(fileStatements);
            }
            catch (CassandraException e)
            {
                System.err.printf("Error parsing CQL from %s : %s%n", schemaFile, e);
                if (options.debug)
                    e.printStackTrace();
                System.exit(1);
            }
            catch (Exception e)
            {
                System.err.printf("Error parsing CQL from %s%n", schemaFile);
                e.printStackTrace();
                System.exit(1);
            }
        }

        ClientState clientState = ClientState.forInternalCalls();
        clientState.setKeyspace(options.keyspace);
        QueryProcessor.executeDDLStatements(statements, clientState);
    }

    private static Collection<Map.Entry<Descriptor, Set<Component>>> collectDescriptors(Options options, ColumnFamilyStore cfs)
    {
        Collection<Map.Entry<Descriptor, Set<Component>>> descriptorsAndComponents;
        if (options.filesAndDirs != null)
        {
            // map all files and directories from the --sstable-files argument
            descriptorsAndComponents = options.filesAndDirs
                    .stream()
                    .flatMap(path -> {
                        if (Files.isRegularFile(path))
                        {
                            System.out.printf("Will try performing upgrade/downgrade on file %s%n", path);
                            return Stream.of(path.toFile());
                        }

                        if (Files.isDirectory(path))
                        {
                            System.out.printf("Collecting sstables in directory %s%n", path);
                            try
                            {
                                return Files.list(path)
                                            // filter out other folders (e.g. snapshots, backups)
                                            .filter(Files::isRegularFile)
                                            // filter out other non-sstable files
                                            .filter(p -> Descriptor.validFilename(p.getFileName().toString()))
                                            // map to java.io.File (removed w/ DB-3002)
                                            .map(Path::toFile)
                                            // only consider the data component
                                            .filter(f -> Descriptor.componentFromFilename(f) == Component.DATA);
                            }
                            catch (IOException e)
                            {
                                throw new RuntimeException(e);
                            }
                        }

                        return Stream.empty();
                    })
                    // map regular file to Descriptor+Component
                    .map(Descriptor::fromFilenameWithComponent)
                    // map to a Map.Entry (for the loop below)
                    .map(pair -> Maps.immutableEntry(pair.left, SSTable.discoverComponentsFor(pair.left)))
                    .collect(Collectors.toList());
        }
        else
        {
            Directories.SSTableLister lister = cfs.getDirectories().sstableLister(Directories.OnTxnErr.THROW);
            if (options.snapshot != null)
                lister.onlyBackups(true).snapshots(options.snapshot);
            else if (options.backups)
                lister.onlyBackups(true);
            else
                lister.includeBackups(false);

            descriptorsAndComponents = lister.list().entrySet();
        }
        return descriptorsAndComponents;
    }

    static class Options
    {
        public final String keyspace;
        public final String table;
        public final String snapshot;

        public final List<Path> filesAndDirs;

        public boolean backups;
        public boolean debug;
        public boolean keepSource;
        public boolean keepGeneration;
        public String outputDir;
        public double throughput = Double.MAX_VALUE;
        public List<Path> schemaFiles = new ArrayList<>();
        public Path tempStorageDir;

        private Options(String keyspace, String table, String snapshot)
        {
            this.keyspace = keyspace;
            this.table = table;
            this.snapshot = snapshot;

            this.filesAndDirs = null;
        }

        private Options(String keyspace, String table, List<Path> filesAndDirs)
        {
            this.keyspace = keyspace;
            this.table = table;
            this.snapshot = null;

            this.filesAndDirs = filesAndDirs;
        }

        public static Options parseArgs(String[] cmdArgs, String toolname)
        {
            CommandLineParser parser = new GnuParser();
            CmdLineOptions options = getCmdLineOptions();
            try
            {
                CommandLine cmd = parser.parse(options, cmdArgs, false);

                if (cmd.hasOption(HELP_OPTION))
                {
                    printUsage(options, toolname);
                    System.exit(0);
                }

                String[] args = cmd.getArgs();
                Options opts;
                if (cmd.hasOption(SSTABLE_FILES))
                {
                    if (args.length != 2)
                    {
                        String msg = args.length < 2 ? "Missing arguments "+args.length : "Too many arguments";
                        errorMsg(msg, options, toolname);
                        System.exit(1);
                    }

                    if (cmd.hasOption(BACKUPS_OPTION))
                    {
                        errorMsg(String.format("--%s option is not valid with --%s option", BACKUPS_OPTION, SSTABLE_FILES), options, toolname);
                        System.exit(1);
                    }

                    String keyspace = args[0];
                    String table = args[1];

                    List<Path> sstables = new ArrayList<>();
                    for (String arg : cmd.getOptionValues(SSTABLE_FILES))
                    {
                        try
                        {
                            Path path = Paths.get(arg);
                            if (!Files.isReadable(path))
                            {
                                errorMsg(String.format("Argument '%s' is not a readable file or directory", arg), options, toolname);
                                System.exit(1);
                            }
                            sstables.add(path);
                        }
                        catch (Exception e)
                        {
                            errorMsg(String.format("Argument '%s' is not valid path: %s", arg, e), options, toolname);
                            System.exit(1);
                        }
                    }
                    opts = new Options(keyspace, table, sstables);

                    if (cmd.hasOption(SCHEMA))
                    {
                        List<Path> schemaFiles = new ArrayList<>();
                        for (String schemaCql : cmd.getOptionValues(SCHEMA))
                        {
                            Path p = Paths.get(schemaCql);
                            if (!Files.isRegularFile(p) || !Files.isReadable(p))
                            {
                                errorMsg(String.format("Schema file %s is not a readable file", schemaCql), options, toolname);
                                System.exit(1);
                            }
                            schemaFiles.add(p);
                        }
                        opts.schemaFiles = schemaFiles;

                        Path tempStorage;
                        if (cmd.hasOption(TEMP_STORAGE))
                        {
                            tempStorage = Paths.get(cmd.getOptionValue(TEMP_STORAGE));
                        }
                        else
                        {
                            tempStorage = Paths.get(System.getProperty("java.io.tmpdir") != null
                                                    ? System.getProperty("java.io.tmpdir")
                                                    : "/tmp").resolve(toolname + ThreadLocalRandom.current().nextLong());
                        }
                        try
                        {
                            opts.tempStorageDir = Files.createDirectories(tempStorage);
                        }
                        catch (IOException e)
                        {
                            errorMsg(String.format("Failed to create/use temporary storage-directory %s: %s", tempStorage, e), options, toolname);
                            System.exit(1);
                        }
                        if (!Files.isReadable(opts.tempStorageDir) || !Files.isWritable(opts.tempStorageDir))
                        {
                            errorMsg(String.format("Temporary storage-directory %s is not read/writeable", tempStorage), options, toolname);
                            System.exit(1);
                        }
                        try (Stream<Path> str = Files.list(opts.tempStorageDir))
                        {
                            if (str.anyMatch(p -> {
                                String n = p.getFileName().toString();
                                return !n.equals(".") && !n.equals("..");
                            }))
                            {
                                errorMsg(String.format("Temporary storage-directory %s is not empty, but must be empty", tempStorage), options, toolname);
                                System.exit(1);
                            }
                        }
                        catch (IOException e)
                        {
                            errorMsg(String.format("Failed to list contents of femporary storage-directory %s: %s", tempStorage, e), options, toolname);
                            System.exit(1);
                        }
                    }
                    else
                    {
                        if (cmd.hasOption(TEMP_STORAGE))
                        {
                            errorMsg(String.format("--%s is not supported without --%s.", TEMP_STORAGE, SCHEMA),
                                     options, toolname);
                            System.exit(1);
                        }
                    }
                }
                else
                {
                    if (args.length >= 4 || args.length < 2)
                    {
                        String msg = args.length < 2 ? "Missing arguments" : "Too many arguments";
                        errorMsg(msg, options, toolname);
                        System.exit(1);
                    }

                    String keyspace = args[0];
                    String table = args[1];
                    String snapshot = null;
                    if (args.length == 3)
                    {
                        if (cmd.hasOption(BACKUPS_OPTION))
                        {
                            errorMsg("Snapshots cannot be combined with the -b/--backups option.", options, toolname);
                            System.exit(1);
                        }
                        snapshot = args[2];
                    }
                    opts = new Options(keyspace, table, snapshot);

                    if (cmd.hasOption(SCHEMA))
                    {
                        errorMsg(String.format("--%s option is not supported without --%s. " +
                                               "Use --%s to specify the sstable directories or files.",
                                               SCHEMA, SSTABLE_FILES, SSTABLE_FILES),
                                 options, toolname);
                        System.exit(1);
                    }

                    opts.backups = cmd.hasOption(BACKUPS_OPTION);

                    if (cmd.hasOption(SCHEMA))
                    {
                        errorMsg(String.format("--%s option is not supported without --%s.", SCHEMA, SSTABLE_FILES),
                                 options, toolname);
                        System.exit(1);
                    }
                    if (cmd.hasOption(TEMP_STORAGE))
                    {
                        errorMsg(String.format("--%s option is not supported without --%s and --%s.", TEMP_STORAGE, SCHEMA, SSTABLE_FILES),
                                 options, toolname);
                        System.exit(1);
                    }
                }

                opts.debug = cmd.hasOption(DEBUG_OPTION);
                opts.keepSource = cmd.hasOption(KEEP_SOURCE);
                opts.keepGeneration = cmd.hasOption(KEEP_GENERATION);

                if (opts.keepGeneration && opts.keepSource && !cmd.hasOption(OUTPUT_DIR))
                {
                    errorMsg(String.format("Options --%s and --%s are exclusive, if --%s is not specified.",
                                           KEEP_SOURCE, KEEP_GENERATION, OUTPUT_DIR),
                             options, toolname);
                    System.exit(1);
                }

                if (cmd.hasOption(OUTPUT_DIR))
                    opts.outputDir = cmd.getOptionValue(OUTPUT_DIR);

                if (cmd.hasOption(THROUGHPUT))
                    opts.throughput = Double.parseDouble(cmd.getOptionValue(THROUGHPUT)) * 1024.0 * 1024.0;

                return opts;
            }
            catch (ParseException e)
            {
                errorMsg(e.getMessage(), options, toolname);
                return null;
            }
        }

        private static void errorMsg(String msg, CmdLineOptions options, String toolname)
        {
            System.err.println(msg);
            printUsage(options, toolname);
            System.exit(1);
        }

        private static CmdLineOptions getCmdLineOptions()
        {
            CmdLineOptions options = new CmdLineOptions();
            options.addOption(null, DEBUG_OPTION,          "Display stack traces");
            options.addOption("b",  BACKUPS_OPTION,        "Rewrite incremental backups for the given table");
            options.addOption("h",  HELP_OPTION,           "Display this help message");
            options.addOption("k",  KEEP_SOURCE,           "Do not delete the source sstables.");
            options.addOption("o",  OUTPUT_DIR, true,      "Parent output directory for sstables, source dir if unset");
            options.addOption("t",  THROUGHPUT, true,      "Disk throughput rate limit in MB/s, unlimited if unset");
            options.addOption(null, KEEP_GENERATION, false, String.format("Keep the sstable generation. Do not use this option " +
                                                            "in combination with --%s.", KEEP_SOURCE));

            Option opt = new Option(null, SSTABLE_FILES, true,   "Instead of processing all sstables in the " +
                                                                 "configured data directories, process the sstables provided via " +
                                                                 "this option. If an sstable file is specified, it will be used directly. " +
                                                                 "If a directory is specified, all sstables in that directory will be " +
                                                                 "processed. Snapshots and backups are not supported with this option. " +
                                                                 "This option accepts multiple values, so do not place this option right " +
                                                                 "before the mandatory <keyspace>/<table> arguments.");
            opt.setValueSeparator(',');
            opt.setArgs(Option.UNLIMITED_VALUES);
            options.addOption(opt);

            opt = new Option(null, SCHEMA, true, "Used to specify a CQL DDL file to include. " +
                                                 "It is possible to specify multiple DDL files by repeating this option.");
            opt.setValueSeparator(',');
            opt.setArgs(Option.UNLIMITED_VALUES);
            options.addOption(opt);

            options.addOption(null, TEMP_STORAGE, true, String.format("When using --%s, this directory specifies the location " +
                                                                      "of the temporary data. The directory and its contents will be deleted " +
                                                                      "when the tool terminates. Must not be shared with other tool instances. " +
                                                                      "The directory must be empty. If not specified, a new, empty directory in " +
                                                                      "will be created in the directory specified via the system property " +
                                                                      "java.io.tmpdir (defaults to /tmp).", SCHEMA));

            return options;
        }

        public static void printUsage(CmdLineOptions options, String toolname)
        {
            String usage = String.format("%s [options] <keyspace> <table> [snapshot]", toolname);
            StringBuilder header = new StringBuilder();
            header.append("--\n");
            header.append("Rewrites the sstables in the given table (or snapshot) to the target version." );
            header.append("The snapshot option will only rewrite the specified snapshot. Rewriting " );
            header.append("snapshots is required before attempting to restore a snapshot taken in a " );
            header.append("different version than is currently running. " );
            header.append("This will replace the files in the given snapshot as well as break any " );
            header.append("hard links to live sstables. The -b/--backups option may not be combined with " );
            header.append("the snapshot option. If -o/--output-dir is provided, rewritten files will be placed " );
            header.append(" at <output-dir>/<keyspace>/<table+id>. The -t/--throughput option can be set ");
            header.append(" to limit max disk read rate in MB/s.");
            header.append("\n--\n");
            header.append("Options are:");
            new HelpFormatter().printHelp(usage, header.toString(), options, "");
        }
    }

    public static final class RegraderConfigurationLoader implements ConfigurationLoader {

        static Options options;

        @Override
        public Config loadConfig() throws ConfigurationException
        {
            return loadConfig(null);
        }

        @Override
        public Config loadConfig(URL url) throws ConfigurationException
        {
            Config cfg = new Config();

            // set some parameters, that must be there

            cfg.commitlog_sync = Config.CommitLogSync.periodic;
            cfg.commitlog_sync_period_in_ms = Integer.MAX_VALUE;

            cfg.endpoint_snitch = "SimpleSnitch";

            // disable some more stuff, paranoia... but better safe than sorry

            cfg.auto_bootstrap = false;
            cfg.auto_snapshot = false;
            cfg.hinted_handoff_enabled = false;
            cfg.storage_port = -1;
            cfg.native_transport_port = -1;
            cfg.native_transport_port_ssl = -1;
            cfg.start_native_transport = false;

            // partitioner, just assume the default...

            cfg.partitioner = "Murmur3Partitioner";

            // setup the directories

            cfg.data_file_directories = new String[]{ options.tempStorageDir.resolve("data").toString() };
            cfg.commitlog_directory = options.tempStorageDir.resolve("commitlog").toString();
            cfg.cdc_raw_directory = options.tempStorageDir.resolve("cdc_raw").toString();
            cfg.hints_directory = options.tempStorageDir.resolve("hints").toString();
            cfg.saved_caches_directory = options.tempStorageDir.resolve("saved_caches").toString();

            return cfg;
        }
    }
}

