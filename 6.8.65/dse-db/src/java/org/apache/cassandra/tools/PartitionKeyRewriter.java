/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package org.apache.cassandra.tools;
import org.apache.cassandra.concurrent.TPC;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableWriterCreationHelper;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JavaVersionDependent;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Collections;
import java.util.NoSuchElementException;
import java.util.Scanner;
import java.util.stream.Stream;

/**
 * Creates a new SSTable based on the existing Data file and new partition keys. New SSTable has contents - clustering,
 * static, normal columns, etc of the old SSTable and partition keys from the given file. If there is not enough partition
 * keys in the file, this class will generate PKs as collisions for the existing ones.
 *
 * Partition keys file format - <token>,<partition key in text format, fields are separated by :>
 */
public class PartitionKeyRewriter
{
    static
    {
        JavaVersionDependent.preventIllegalAccessWarnings();
        DatabaseDescriptor.clientInitialization();
        TPC.ensureInitialized(true);
    }

    public static void main(String[] args)
    {
        Options opts = Options.parseArgs(args);
        if (opts == null) {
            System.exit(1);
        }

        File[] inputSSTables = opts.inputFolder.listFiles((d, name) -> name.endsWith("-Data.db"));
        assert inputSSTables != null : String.format("Did not find any Data files in %s", opts.inputFolder);

        // assuming the same metadata for all SSTables in a folder
        Descriptor inputDescriptor = Descriptor.fromFilename(inputSSTables[0]);
        TableMetadata metadata = null;
        IPartitioner partitioner = null;
        Token startToken = null;
        Token endToken = null;
        PartitionKeysSource pkSourceData = null;
        CompositeType pkType = null;
        SSTableReader sstable = null;
        try
        {
            metadata = Util.metadataFromSSTable(inputDescriptor);
            sstable = SSTableReader.openNoValidation(inputDescriptor, TableMetadataRef.forOfflineTools(metadata));
            partitioner = sstable.getPartitioner();
            sstable.selfRef().release();
            startToken = partitioner.getTokenFactory().fromString(opts.tokenStart);
            endToken = partitioner.getTokenFactory().fromString(opts.tokenEnd);
            pkSourceData = findPositionInKeySource(opts.partitionKeysSource, partitioner.getTokenFactory(), startToken, endToken);

            if (!(metadata.partitionKeyType instanceof CompositeType))
                throw new RuntimeException("Only composite partition keys are supported are supported");

            pkType = (CompositeType) metadata.partitionKeyType;
        }
        catch (IOException e)
        {
            e.printStackTrace(System.err);
            System.exit(1);
        }

        if (pkSourceData.filePosition == -1)
        {
            System.err.println("There are 0 tokens that fit given bounds");
            System.exit(1);
        }

        for (File inputSSTable : inputSSTables)
        {
            try
            {
                inputDescriptor = Descriptor.fromFilename(inputSSTable);
                Descriptor outputDescriptor = new Descriptor(opts.outputFolder,
                                                             inputDescriptor.ksname,
                                                             inputDescriptor.cfname,
                                                             generation(opts.generationPrefix, inputDescriptor.generation),
                                                             inputDescriptor.formatType);
                sstable = SSTableReader.openNoValidation(inputDescriptor, TableMetadataRef.forOfflineTools(metadata));
                ISSTableScanner sstableScanner = sstable.getScanner();

                Stream<UnfilteredRowIterator> partitions = Util.iterToStream(sstableScanner);
                SSTableWriter.Factory factory = inputDescriptor.getFormat().getWriterFactory();
                SSTableWriter writer = factory.open(outputDescriptor,
                                                    SSTableWriterCreationHelper.toReplace(sstable),
                                                    Collections.emptyList(), sstable.components(),
                                                    LifecycleTransaction.offline(OperationType.RELOCATE).sstableTracker());

                int collisionsPerKey = (int) (sstable.estimatedKeys() / pkSourceData.availableTokens);
                if (collisionsPerKey > 0)
                    System.out.println(String.format("SSTable %s has around %s keys; will generate %s collisions per key",
                                                     inputDescriptor, sstable.estimatedKeys(), collisionsPerKey));
                rewriteTable(writer,
                             inputDescriptor,
                             partitions::iterator,
                             pkSourceData.getScanner(),
                             partitioner,
                             pkType,
                             collisionsPerKey);
            }
            catch (IOException e)
            {
                e.printStackTrace(System.err);
            }
            finally
            {
                sstable.selfRef().release();
            }
        }
    }

    private static int generation(int prefix, int inputGeneration)
    {
        return Integer.parseInt(String.valueOf(prefix) + String.valueOf(inputGeneration));
    }

    private static void rewriteTable(SSTableWriter writer,
                                     Descriptor inputDescriptor,
                                     Iterable<UnfilteredRowIterator> partitions,
                                     Scanner pkSourceScanner,
                                     IPartitioner partitioner,
                                     CompositeType pkType,
                                     int collisionsPerKey)
    {
        System.out.println(String.format("Rewriting SSTable %s to %s", inputDescriptor, writer.descriptor));
        int collisions = collisionsPerKey;
        int idx = 0;
        DecoratedKey dk = null;
        for (UnfilteredRowIterator partition : partitions)
        {
            try
            {
                if (collisions == collisionsPerKey)
                {
                    String pkString = pkSourceScanner.nextLine().split(",")[1];
                    dk = partitioner.decorateKey(pkType.fromString(pkString));
                    collisions = 0;
                }
                else
                {
                    dk = partitioner.decorateKey(ByteBufferUtil.generateMurmurCollision(dk.getKey(),
                            (byte) (collisions >>> 24),
                            (byte) (collisions >>> 16),
                            (byte) (collisions >>> 8),
                            (byte) collisions));
                    collisions++;
                }

                ReplacedPKUnfilteredRowIterator newPartition = new ReplacedPKUnfilteredRowIterator(dk, partition);
                writer.append(newPartition);
                idx++;
            }
            catch (NoSuchElementException e)
            {
                System.err.println("We ran out of PKs, closing SSTable.");
                break;
            }
        }

        writer.finish(false);
        writer.close();
        System.out.println(String.format("Wrote %s partitions", idx));
    }

    private static PartitionKeysSource findPositionInKeySource(File partitionKeysSource, Token.TokenFactory tokenFactory, Token start, Token end) throws FileNotFoundException
    {
        long availableTokens = 0;
        int pos = -1;
        Scanner pkScanner = new Scanner(partitionKeysSource);
        int p = 0;
        while (pkScanner.hasNextLine())
        {
            String line = pkScanner.nextLine();
            Token t = tokenFactory.fromString(line.split(",")[0]);
            int startCmp = t.compareTo(start);
            int endCmp = t.compareTo(end);

            if (startCmp >= 0 && endCmp <= 0 && pos == -1)
            {
                pos = p;
                availableTokens++;
            }
            else if (startCmp >= 0 && endCmp <= 0)
                availableTokens++;
            else if (endCmp > 0)
                break;
            p++;
        }
        System.out.println(String.format("There are %s available PKs, first position is %s", availableTokens, pos));
        return new PartitionKeysSource(partitionKeysSource, pos, availableTokens);
    }

    private static class PartitionKeysSource
    {
        public final File partitionKeysSource;
        public final int filePosition;
        public final long availableTokens;

        public PartitionKeysSource(File partitionKeysSource, int filePosition, long availableTokens)
        {
            this.partitionKeysSource = partitionKeysSource;
            this.filePosition = filePosition;
            this.availableTokens = availableTokens;
        }

        public Scanner getScanner() throws FileNotFoundException
        {
            Scanner scanner = new Scanner(partitionKeysSource);
            // skip lines until we reach partition keys within given bounds
            for (int i = 0; i < filePosition; i++)
            {
                scanner.nextLine();
            }
            return scanner;
        }
    }

    private static class ReplacedPKUnfilteredRowIterator implements UnfilteredRowIterator
    {
        private final DecoratedKey newPartitionkey;
        private final UnfilteredRowIterator iterator;

        public ReplacedPKUnfilteredRowIterator(DecoratedKey newPartitionKey, UnfilteredRowIterator iterator)
        {
            this.newPartitionkey = newPartitionKey;
            this.iterator = iterator;
        }

        @Override
        public boolean hasNext()
        {
            return iterator.hasNext();
        }

        @Override
        public Unfiltered next()
        {
            return iterator.next();
        }

        @Override
        public TableMetadata metadata()
        {
            return iterator.metadata();
        }

        @Override
        public boolean isReverseOrder()
        {
            return iterator.isReverseOrder();
        }

        @Override
        public RegularAndStaticColumns columns()
        {
            return iterator.columns();
        }

        @Override
        public DecoratedKey partitionKey()
        {
            return newPartitionkey;
        }

        @Override
        public Row staticRow()
        {
            return iterator.staticRow();
        }

        @Override
        public DeletionTime partitionLevelDeletion()
        {
            return iterator.partitionLevelDeletion();
        }

        @Override
        public EncodingStats stats()
        {
            return iterator.stats();
        }

        @Override
        public void close()
        {
            iterator.close();
        }
    }

    private static class Options
    {
        // <input Data path> <output folder path> <token start> <token end> <path to a source of partition keys> <generationPrefix>
        public final File inputFolder;
        public final File outputFolder;
        public final File partitionKeysSource;

        public final String tokenStart;
        public final String tokenEnd;

        public final int generationPrefix;

        private Options(File inputFolder, File outputFolder, File partitionKeysSource, String tokenStart, String tokenEnd, int generationPrefix)
        {
            this.inputFolder = inputFolder;
            this.outputFolder = outputFolder;
            this.partitionKeysSource = partitionKeysSource;
            this.tokenStart = tokenStart;
            this.tokenEnd = tokenEnd;
            this.generationPrefix = generationPrefix;
        }

        public static Options parseArgs(String[] args)
        {
            try
            {
                if (args.length != 6)
                    throw new IllegalArgumentException("Wrong number of arguments: " + args.length);

                File inputFolder = new File(args[0]);
                if (!inputFolder.exists())
                    throw new IllegalArgumentException("Data file " + inputFolder.getAbsolutePath() + " does not exist");
                else if (!inputFolder.isDirectory())
                    throw new IllegalArgumentException("Input directory " + inputFolder + " is not a directory");

                File outputFolder = new File(args[1]);
                if (!outputFolder.exists())
                    throw new IllegalArgumentException("Output directory " + outputFolder.getAbsolutePath() + " does not exist");
                else if (!outputFolder.isDirectory())
                    throw new IllegalArgumentException("Output directory " + outputFolder + " is not a directory");

                File partitionKeysSource = new File(args[2]);
                if (!partitionKeysSource.exists())
                    throw new IllegalArgumentException("Partition keys file " + partitionKeysSource.getAbsolutePath() + "does not exist");

                String startToken = args[3];
                String endToken = args[4];

                int generationPrefix = Integer.parseInt(args[5]);

                return new Options(inputFolder, outputFolder, partitionKeysSource, startToken, endToken, generationPrefix);
            }
            catch (Exception e)
            {
                errorMsg(e.getMessage());
                return null;
            }
        }

        private static void errorMsg(String msg)
        {
            System.err.println(msg);
            printUsage();
        }

        private static void printUsage()
        {
            String usage = "usage: <path to input folder> <path to output folder> <path to partition keys> <token start> <token end> <generation prefix>";
            System.out.println(usage);
        }
    }
}
