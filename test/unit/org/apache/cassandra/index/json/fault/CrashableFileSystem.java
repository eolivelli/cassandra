/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.json.fault;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.CopyOption;
import java.nio.file.DirectoryStream;
import java.nio.file.FileStore;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.FileAttributeView;
import java.nio.file.attribute.FileStoreAttributeView;
import java.nio.file.attribute.FileTime;
import java.nio.file.spi.FileSystemProvider;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.cassandra.io.filesystem.ForwardingFileChannel;
import org.apache.cassandra.io.filesystem.ForwardingFileSystem;
import org.apache.cassandra.io.filesystem.ForwardingFileSystemProvider;

/**
 * The layer of {@link FaultyFileSystem} that applies the {@link FileFaults} and knows what the syncs made durable.
 * <p>
 * It keeps for each file the content of its last sync and the ranges written since, and for the names a log of the
 * changes that no sync of their directory followed. A machine crash undoes them. Its paths are those of the real file
 * system.
 * <p>
 * Its monitor guards all its state and every change of the files; no fault is applied while it is held.
 */
final class CrashableFileSystem extends ForwardingFileSystem
{
    private final Provider provider;
    private final FileFaults faults;
    private final FileTime created = FileTime.from(Instant.now().truncatedTo(ChronoUnit.MILLIS));

    /** The files that were created or changed through this file system, by absolute path. Hard links share one. */
    private final Map<Path, Inode> files = new HashMap<>();
    /** The files that were seen to change without this file system, with what was seen. */
    private final Map<Path, String> changedOutside = new TreeMap<>();
    /** The changes of names that are not durable, in their order. */
    private final List<NameChange> nameChanges = new ArrayList<>();

    private static final int TRANSFER_BUFFER_SIZE = 1 << 20;

    private volatile Predicate<String> allowChangesOutside = file -> false;

    CrashableFileSystem(FileSystem delegate, FileFaults faults)
    {
        super(delegate);
        this.provider = new Provider(delegate.provider());
        this.faults = faults;
    }

    @Override
    public FileSystemProvider provider()
    {
        return provider;
    }

    void allowChangesOutside(Predicate<String> files)
    {
        allowChangesOutside = allowChangesOutside.or(files);
    }

    private static Path key(Path path)
    {
        return path.toAbsolutePath().normalize();
    }

    private static boolean isBelow(Path path, Path directory)
    {
        return path.startsWith(directory) && !path.equals(directory);
    }

    // The content of the files

    /** A write of {@code length} bytes, or a truncation at {@code position} when the length is -1. */
    private static final class Change
    {
        static final int TRUNCATION = -1;

        final long position;
        final long length;

        Change(long position, long length)
        {
            this.position = position;
            this.length = length;
        }

        @Override
        public String toString()
        {
            return length == TRUNCATION ? "truncation at " + position : "write of " + length + " bytes at " + position;
        }
    }

    private static final class Inode
    {
        /** One of the names of the file, null when it has none left. */
        Path path;
        /** The size and the modification time after the last change. */
        long size;
        FileTime time;
        /** The content that is durable, null when it is that of the file. */
        byte[] durable;
        FileTime durableTime;
        /** Whether a sync failed, after which the durable content cannot be read from the file any more. */
        boolean lostBytes;
        /** The changes since the last sync. */
        final List<Change> changes = new ArrayList<>();

        /** @return the copy that a crash keeps while the process goes on with this one */
        Inode copy()
        {
            Inode copy = new Inode();
            copy.size = size;
            copy.lostBytes = lostBytes;
            copy.durable = durable;
            copy.durableTime = durableTime;
            copy.changes.addAll(changes);
            return copy;
        }

        /** Must be called before each change of the content, and before the last name of the file goes. */
        void keepDurable() throws IOException
        {
            if (durable != null || path == null)
                return;
            durable = Files.readAllBytes(path);
            durableTime = Files.getLastModifiedTime(path);
        }

        void changed(Change change) throws IOException
        {
            // nothing can read a file without name, and no crash brings back what is written to it
            if (path == null)
                return;
            changes.add(change);
            readAttributes();
        }

        void readAttributes() throws IOException
        {
            size = Files.size(path);
            time = Files.getLastModifiedTime(path);
        }

        /** @return what differs from the last change that was seen, null for nothing */
        String changeOutside(Path name) throws IOException
        {
            if (size != Files.size(name))
                return "of " + size + " bytes, now " + Files.size(name);
            return time.equals(Files.getLastModifiedTime(name)) ? null : "written";
        }

        void sync() throws IOException
        {
            if (durable == null || path == null)
                return;
            durable = lostBytes ? Arrays.copyOf(apply(null, null), Math.toIntExact(size)) : null;
            durableTime = Files.getLastModifiedTime(path);
            changes.clear();
        }

        void failSync()
        {
            lostBytes |= !changes.isEmpty();
            changes.clear();
        }

        /** @return what a crash of the machine leaves; without random generator, only what is durable */
        byte[] afterCrash(Random random, List<String> report) throws IOException
        {
            if (durable == null)
                return Files.readAllBytes(path);
            return random == null ? durable : apply(random, report);
        }

        /** @return the durable content with the changes that the random generator keeps, all of them when it is null */
        byte[] apply(Random random, List<String> report) throws IOException
        {
            if (changes.isEmpty())
                return durable;
            long capacity = durable.length;
            for (Change change : changes)
                capacity = Math.max(capacity, change.position + change.length);
            byte[] content = Arrays.copyOf(durable, Math.toIntExact(capacity));
            int length = durable.length;
            try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ))
            {
                for (Change change : changes)
                {
                    int position = (int) Math.min(change.position, Integer.MAX_VALUE);
                    int fate = random == null ? 0 : random.nextInt(4);
                    if (random != null)
                        report.add(change + " of " + path + (fate == 0 ? " kept" : fate == 1 ? " lost" : fate == 2 ? " cut" : " zeroed"));
                    if (fate == 1)
                        continue;
                    if (change.length == Change.TRUNCATION)
                    {
                        length = Math.min(position, length);
                        continue;
                    }
                    int written = (int) change.length;
                    // fate 2: the write is cut, fate 3: its size is durable and its bytes are not
                    int kept = fate == 2 ? random.nextInt(written + 1) : written;
                    if (kept == 0)
                        continue;
                    Arrays.fill(content, Math.min(position, length), position + kept, (byte) 0);
                    if (fate != 3)
                        read(channel, ByteBuffer.wrap(content, position, kept), position);
                    length = Math.max(length, position + kept);
                }
            }
            return Arrays.copyOf(content, length);
        }

        /** Reads up to the end of the file, which may have been truncated since the write. */
        private static void read(FileChannel channel, ByteBuffer target, long position) throws IOException
        {
            long offset = position - target.position();
            while (target.hasRemaining())
            {
                if (channel.read(target, offset + target.position()) < 0)
                    return;
            }
        }
    }

    private Inode inode(Path key) throws IOException
    {
        Inode inode = files.get(key);
        if (inode == null)
        {
            inode = new Inode();
            name(key, inode);
            inode.readAttributes();
            if (isNew(key))
                changedOutside.put(key, "written");
        }
        return inode;
    }

    /** @return whether a file that is not known was written after the creation of this file system */
    private boolean isNew(Path key) throws IOException
    {
        return Files.getLastModifiedTime(key).compareTo(created) >= 0;
    }

    /** Must be called before each change of a file, which hides the earlier ones. */
    private void noteChangeOutside(Inode inode) throws IOException
    {
        String change = inode.path == null ? null : inode.changeOutside(inode.path);
        if (change != null)
            changedOutside.put(inode.path, change);
    }

    private void name(Path key, Inode inode)
    {
        files.put(key, inode);
        if (inode.path == null)
            inode.path = key;
    }

    /** Removes a name after its file is gone. The caller has called {@link Inode#keepDurable}. */
    private void unname(Path key)
    {
        Inode inode = files.remove(key);
        if (inode == null || !key.equals(inode.path))
            return;

        inode.path = null;
        for (Map.Entry<Path, Inode> other : files.entrySet())
        {
            if (other.getValue() == inode)
                inode.path = other.getKey();
        }
        if (inode.path == null)
            inode.changes.clear();
    }

    private boolean isLastName(Path key)
    {
        Inode inode = files.get(key);
        return inode == null || files.values().stream().filter(other -> other == inode).count() == 1;
    }

    // The names

    /** A creation, a deletion, or a rename when {@code from} is not null. */
    private static final class NameChange
    {
        final Path from;
        final Path path;
        /** What the name was before: null for nothing. */
        final Node before;

        NameChange(Path from, Path path, Node before)
        {
            this.from = from;
            this.path = path;
            this.before = before;
        }

        @Override
        public String toString()
        {
            return from != null ? "rename " + from + " to " + path : (before == null ? "create " : "delete ") + path;
        }
    }

    /** A file, or a directory when the inode is null. */
    private static final class Node
    {
        final Inode inode;

        Node(Inode inode)
        {
            this.inode = inode;
        }
    }

    private static final Node DIRECTORY = new Node(null);

    /** Must be called before a file or directory is deleted or replaced: a crash can bring it back. */
    private Node nodeToDrop(Path key) throws IOException
    {
        if (Files.isDirectory(key, LinkOption.NOFOLLOW_LINKS))
            return DIRECTORY;
        if (!Files.exists(key, LinkOption.NOFOLLOW_LINKS))
            return null;
        Inode inode = inode(key);
        inode.keepDurable();
        return new Node(inode);
    }

    /**
     * Makes durable the changes of the names in a directory, or only the creation of the directory and of its parents
     * when what is synced is a file of it.
     */
    private void syncDirectory(Path directory, boolean names)
    {
        for (int i = nameChanges.size() - 1; i >= 0; i--)
        {
            NameChange change = nameChanges.get(i);
            boolean inDirectory = names && (directory.equals(currentParent(i, change.path)) ||
                                            change.from != null && directory.equals(currentParent(i, change.from)));
            boolean createsAncestor = change.from == null && change.before == null && directory.startsWith(change.path);
            if (!inDirectory && !createsAncestor)
                continue;

            nameChanges.remove(i);
            if (change.from == null && change.before == DIRECTORY)
            {
                // so are the deletions of what it contained
                for (int j = i - 1; j >= 0; j--)
                {
                    if (!isBelow(nameChanges.get(j).path, change.path))
                        continue;
                    nameChanges.remove(j);
                    i--;
                }
            }
            if (change.from != null)
            {
                // the earlier changes below a renamed directory now are below its new name
                for (int j = 0; j < i; j++)
                    nameChanges.set(j, moved(nameChanges.get(j), change.from, change.path));
            }
        }
    }

    private static NameChange moved(NameChange change, Path from, Path to)
    {
        if (!isBelow(change.path, from) && (change.from == null || !isBelow(change.from, from)))
            return change;
        return new NameChange(change.from == null ? null : moved(change.from, from, to), moved(change.path, from, to), change.before);
    }

    private static Path moved(Path path, Path from, Path to)
    {
        if (path.equals(from))
            return to;
        return path.startsWith(from) ? to.resolve(from.relativize(path)) : path;
    }

    /** @return the directory of a name of the change at an index, under the name that later renames gave it */
    private Path currentParent(int index, Path name)
    {
        Path parent = name.getParent();
        for (int i = index + 1; i < nameChanges.size(); i++)
        {
            NameChange later = nameChanges.get(i);
            if (later.from != null)
                parent = moved(parent, later.from, later.path);
        }
        return parent;
    }

    private static void undo(NameChange change, TreeMap<Path, Node> tree)
    {
        if (change.from != null)
        {
            for (Path path : new ArrayList<>(tree.keySet()))
            {
                if (path.startsWith(change.path))
                    tree.put(moved(path, change.path, change.from), tree.remove(path));
            }
        }
        if (change.before != null)
            tree.put(change.path, change.before);
        else
            tree.keySet().removeIf(path -> path.startsWith(change.path));
    }

    synchronized List<String> unsynced(Path directory)
    {
        Path root = key(directory);
        List<String> unsynced = new ArrayList<>();
        for (Map.Entry<Path, Inode> file : new TreeMap<>(files).entrySet())
        {
            if (isBelow(file.getKey(), root) && !file.getValue().changes.isEmpty())
                unsynced.add("write " + file.getKey());
        }
        for (NameChange change : nameChanges)
        {
            if (isBelow(change.path, root))
                unsynced.add(change.toString());
        }
        return unsynced;
    }

    // The crashes

    DiskImage crash(CrashKind kind, Path directory) throws IOException
    {
        return kind == CrashKind.PROCESS ? new Image(key(directory)) : new Image(key(directory), null);
    }

    /** @param report receives what became of each change */
    DiskImage tornCrash(Path directory, long seed, List<String> report) throws IOException
    {
        Image image = new Image(key(directory), new Random(seed));
        report.addAll(image.report);
        return image;
    }

    private final class Image implements DiskImage
    {
        private final Path root;
        private final Map<Path, FileTime> directories = new TreeMap<>();
        private final Map<Path, Inode> names = new TreeMap<>();
        private final Map<Inode, byte[]> contents = new IdentityHashMap<>();
        private final Map<Inode, FileTime> times = new IdentityHashMap<>();
        private final List<NameChange> keptNameChanges = new ArrayList<>();
        /** What a torn crash did to each change. */
        private final List<String> report = new ArrayList<>();

        /** The crash of a process: what is not durable yet stays so. */
        Image(Path root) throws IOException
        {
            this.root = root;
            synchronized (CrashableFileSystem.this)
            {
                checkChangesOutside(root);
                Map<Inode, Inode> copies = new IdentityHashMap<>();
                for (Path path : walk(root))
                {
                    if (Files.isDirectory(path))
                    {
                        directories.put(path, Files.getLastModifiedTime(path));
                        continue;
                    }
                    Inode copy = copies.computeIfAbsent(inode(path), Inode::copy);
                    names.put(path, copy);
                    contents.put(copy, Files.readAllBytes(path));
                    times.put(copy, Files.getLastModifiedTime(path));
                }
                for (NameChange change : nameChanges)
                {
                    if (!isInside(change))
                        continue;
                    Node before = change.before;
                    if (before != null && before.inode != null)
                        before = new Node(copies.computeIfAbsent(before.inode, Inode::copy));
                    keptNameChanges.add(new NameChange(change.from, change.path, before));
                }
            }
        }

        /** The crash of a machine: what is left is durable. */
        Image(Path root, Random random) throws IOException
        {
            this.root = root;
            synchronized (CrashableFileSystem.this)
            {
                checkChangesOutside(root);
                TreeMap<Path, Node> tree = new TreeMap<>();
                for (Path path : walk(root))
                    tree.put(path, Files.isDirectory(path) ? DIRECTORY : new Node(inode(path)));

                List<NameChange> undone = nameChanges.stream().filter(this::isInside).collect(Collectors.toList());
                int kept = random == null ? 0 : random.nextInt(undone.size() + 1);
                if (random != null)
                    undone.forEach(change -> report.add(change + (undone.indexOf(change) < kept ? " kept" : " lost")));
                for (int i = undone.size() - 1; i >= kept; i--)
                    undo(undone.get(i), tree);

                Map<Inode, Inode> copies = new IdentityHashMap<>();
                for (Map.Entry<Path, Node> entry : tree.entrySet())
                {
                    Path path = entry.getKey();
                    Inode inode = entry.getValue().inode;
                    if (inode == null)
                    {
                        directories.put(path, Files.exists(path) ? Files.getLastModifiedTime(path) : created);
                        continue;
                    }
                    Inode copy = copies.get(inode);
                    if (copy == null)
                    {
                        copies.put(inode, copy = new Inode());
                        contents.put(copy, inode.afterCrash(random, report));
                        // without changes the time may have been set since the last sync
                        times.put(copy, inode.path != null && inode.changes.isEmpty() ? Files.getLastModifiedTime(inode.path)
                                                                                      : inode.durableTime);
                    }
                    names.put(path, copy);
                }
                // the content of a directory whose creation is lost
                names.keySet().removeIf(path -> !directories.containsKey(path.getParent()));
            }
        }

        private boolean isInside(NameChange change)
        {
            return isBelow(change.path, root) && (change.from == null || isBelow(change.from, root));
        }

        @Override
        public Map<Path, byte[]> files()
        {
            Map<Path, byte[]> files = new TreeMap<>();
            for (Map.Entry<Path, Inode> name : names.entrySet())
                files.put(name.getKey(), contents.get(name.getValue()));
            return files;
        }

        @Override
        public void restore() throws IOException
        {
            synchronized (CrashableFileSystem.this)
            {
                List<Path> current = walk(root);
                for (int i = current.size() - 1; i >= 0; i--)
                    Files.delete(current.get(i));
                for (Path path : new ArrayList<>(files.keySet()))
                {
                    if (path.startsWith(root))
                        unname(path);
                }
                nameChanges.removeIf(this::isInside);
                changedOutside.keySet().removeIf(path -> path.startsWith(root));

                for (Path directory : directories.keySet())
                    Files.createDirectories(directory);
                Map<Inode, Path> written = new IdentityHashMap<>();
                for (Map.Entry<Path, Inode> name : names.entrySet())
                {
                    Path path = name.getKey();
                    Inode inode = name.getValue();
                    if (written.containsKey(inode))
                        Files.createLink(path, written.get(inode));
                    else
                        Files.write(path, contents.get(inode));
                    written.put(inode, path);
                    name(path, inode);
                }
                for (Map.Entry<Inode, Path> file : written.entrySet())
                {
                    Files.setLastModifiedTime(file.getValue(), times.get(file.getKey()));
                    file.getKey().readAttributes();
                }
                for (Map.Entry<Path, FileTime> directory : directories.entrySet())
                    Files.setLastModifiedTime(directory.getKey(), directory.getValue());
                nameChanges.addAll(keptNameChanges);
            }
        }
    }

    /** @return the directory and all it contains, each directory before its content */
    private static List<Path> walk(Path directory) throws IOException
    {
        try (Stream<Path> paths = Files.walk(directory))
        {
            return paths.collect(Collectors.toList());
        }
    }

    private void checkChangesOutside(Path root) throws IOException
    {
        List<Path> current = walk(root);
        Map<Path, String> outside = new TreeMap<>();
        for (Map.Entry<Path, String> change : changedOutside.entrySet())
        {
            if (change.getKey().startsWith(root))
                outside.put(change.getKey(), change.getValue());
        }
        for (Path path : current)
        {
            if (Files.isDirectory(path))
                continue;
            Inode inode = files.get(path);
            String change = inode != null ? inode.changeOutside(path) : isNew(path) ? "written" : null;
            if (change != null)
                outside.put(path, change);
        }
        Set<Path> existing = new HashSet<>(current);
        for (Path path : files.keySet())
        {
            if (path.startsWith(root) && !existing.contains(path))
                outside.put(path, "removed");
        }
        outside.keySet().removeIf(path -> allowChangesOutside.test(path.toString()));
        if (!outside.isEmpty())
            throw new IllegalStateException("Changed without the file system of the test, so nothing tells what a crash leaves: " + outside);
    }

    private final class Provider extends ForwardingFileSystemProvider
    {
        Provider(FileSystemProvider delegate)
        {
            super(delegate);
        }

        @Override
        public FileChannel newFileChannel(Path path, Set<? extends OpenOption> options, FileAttribute<?>... attrs) throws IOException
        {
            if (options.contains(StandardOpenOption.SYNC) || options.contains(StandardOpenOption.DSYNC) ||
                options.contains(StandardOpenOption.DELETE_ON_CLOSE))
                throw new UnsupportedOperationException("Not reproduced by a crash: " + options);

            Path key = key(path);
            faults.beforeAccess(key.toString());
            boolean append = options.contains(StandardOpenOption.APPEND);
            boolean write = append || options.contains(StandardOpenOption.WRITE);
            Channel tracked;
            long freed = 0;
            synchronized (CrashableFileSystem.this)
            {
                if (!write)
                {
                    if (Files.isDirectory(key))
                        return new DirectoryChannel(key);
                    return new Channel(super.newFileChannel(path, options, attrs), key, files.get(key), false);
                }

                // the truncation is done below, to know what it drops
                Set<OpenOption> others = new HashSet<>(options);
                boolean truncate = others.remove(StandardOpenOption.TRUNCATE_EXISTING);
                boolean existed = Files.exists(key);
                FileChannel channel = super.newFileChannel(path, others, attrs);
                if (!existed)
                    created(key, null);
                tracked = new Channel(channel, key, inode(key), append);
                if (truncate)
                    freed = tracked.truncateTracked(0);
            }
            faults.afterFree(key.toString(), freed);
            return tracked;
        }

        /** Records a file that did not exist: nothing of it is durable. */
        private void created(Path key, Node replaced) throws IOException
        {
            Inode inode = new Inode();
            inode.durable = new byte[0];
            unname(key);
            name(key, inode);
            inode.readAttributes();
            inode.durableTime = inode.time;
            if (inode.size > 0)
                inode.changes.add(new Change(0, inode.size));
            if (replaced != null)
                nameChanges.add(new NameChange(null, key, replaced));
            nameChanges.add(new NameChange(null, key, null));
        }

        @Override
        public DirectoryStream<Path> newDirectoryStream(Path dir, DirectoryStream.Filter<? super Path> filter) throws IOException
        {
            faults.beforeAccess(key(dir).toString());
            return super.newDirectoryStream(dir, filter);
        }

        @Override
        public void createDirectory(Path dir, FileAttribute<?>... attrs) throws IOException
        {
            Path key = key(dir);
            faults.beforeAccess(key.toString());
            synchronized (CrashableFileSystem.this)
            {
                super.createDirectory(dir, attrs);
                nameChanges.add(new NameChange(null, key, null));
            }
        }

        @Override
        public void delete(Path path) throws IOException
        {
            Path key = key(path);
            faults.beforeAccess(key.toString());
            long freed;
            synchronized (CrashableFileSystem.this)
            {
                Node dropped = nodeToDrop(key);
                freed = dropped != null && dropped.inode != null && isLastName(key) ? dropped.inode.size : 0;
                super.delete(path);
                unname(key);
                nameChanges.add(new NameChange(null, key, dropped));
            }
            faults.afterFree(key.toString(), freed);
        }

        @Override
        public boolean deleteIfExists(Path path) throws IOException
        {
            if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS))
                return false;
            try
            {
                delete(path);
                return true;
            }
            catch (NoSuchFileException e)
            {
                return false;
            }
        }

        @Override
        public void move(Path source, Path target, CopyOption... options) throws IOException
        {
            Path from = key(source);
            Path to = key(target);
            faults.beforeAccess(from.toString());
            faults.beforeAccess(to.toString());
            synchronized (CrashableFileSystem.this)
            {
                Node replaced = nodeToDrop(to);
                super.move(source, target, options);
                if (from.equals(to))
                    return;
                unname(to);
                // more than one when a directory is moved
                for (Path name : new ArrayList<>(files.keySet()))
                {
                    if (!name.startsWith(from))
                        continue;
                    Inode inode = files.remove(name);
                    if (name.equals(inode.path))
                        inode.path = null;
                    name(moved(name, from, to), inode);
                }
                nameChanges.add(new NameChange(from, to, replaced));
            }
        }

        @Override
        public void copy(Path source, Path target, CopyOption... options) throws IOException
        {
            Path to = key(target);
            faults.beforeAccess(key(source).toString());
            long size = Files.isDirectory(source) ? 0 : Files.size(source);
            long reserved = 0;
            try
            {
                while (reserved < size)
                    reserved += faults.beforeWrite(to.toString(), size - reserved, size - reserved);
            }
            catch (IOException e)
            {
                faults.afterFree(to.toString(), reserved);
                throw e;
            }
            synchronized (CrashableFileSystem.this)
            {
                Node replaced = nodeToDrop(to);
                super.copy(source, target, options);
                if (Files.isDirectory(to))
                    nameChanges.add(new NameChange(null, to, null));
                else
                    created(to, replaced);
            }
        }

        @Override
        public void createLink(Path link, Path existing) throws IOException
        {
            Path key = key(link);
            faults.beforeAccess(key.toString());
            synchronized (CrashableFileSystem.this)
            {
                super.createLink(link, existing);
                name(key, inode(key(existing)));
                nameChanges.add(new NameChange(null, key, null));
            }
        }

        /** The times that are set through this file system are not changes outside it. */
        @Override
        @SuppressWarnings("unchecked")
        public <V extends FileAttributeView> V getFileAttributeView(Path path, Class<V> type, LinkOption... options)
        {
            V view = super.getFileAttributeView(path, type, options);
            return view != null && type == BasicFileAttributeView.class
                   ? (V) new TrackedAttributeView((BasicFileAttributeView) view, key(path))
                   : view;
        }

        @Override
        public void setAttribute(Path path, String attribute, Object value, LinkOption... options) throws IOException
        {
            synchronized (CrashableFileSystem.this)
            {
                Inode inode = files.get(key(path));
                if (inode != null)
                    noteChangeOutside(inode);
                super.setAttribute(path, attribute, value, options);
                if (inode != null)
                    inode.readAttributes();
            }
        }

        @Override
        public void createSymbolicLink(Path link, Path target, FileAttribute<?>... attrs)
        {
            throw new UnsupportedOperationException("Not reproduced by a crash");
        }

        @Override
        public FileStore getFileStore(Path path) throws IOException
        {
            return new FaultyFileStore(super.getFileStore(path), key(path).toString());
        }
    }

    private final class TrackedAttributeView implements BasicFileAttributeView
    {
        private final BasicFileAttributeView delegate;
        private final Path key;

        TrackedAttributeView(BasicFileAttributeView delegate, Path key)
        {
            this.delegate = delegate;
            this.key = key;
        }

        @Override
        public String name()
        {
            return delegate.name();
        }

        @Override
        public BasicFileAttributes readAttributes() throws IOException
        {
            return delegate.readAttributes();
        }

        @Override
        public void setTimes(FileTime lastModifiedTime, FileTime lastAccessTime, FileTime createTime) throws IOException
        {
            synchronized (CrashableFileSystem.this)
            {
                Inode inode = files.get(key);
                if (inode != null)
                    noteChangeOutside(inode);
                delegate.setTimes(lastModifiedTime, lastAccessTime, createTime);
                if (inode != null)
                    inode.readAttributes();
            }
        }
    }

    /** A channel opened on a directory, which can only be synced. */
    private final class DirectoryChannel extends ForwardingFileChannel
    {
        private final Path directory;

        DirectoryChannel(Path directory)
        {
            super(null);
            this.directory = directory;
        }

        @Override
        protected void implCloseChannel()
        {
        }

        @Override
        public void force(boolean metaData) throws IOException
        {
            faults.beforeSync(directory.toString());
            synchronized (CrashableFileSystem.this)
            {
                syncDirectory(directory, true);
            }
        }
    }

    private interface Write
    {
        long apply() throws IOException;
    }

    private final class Channel extends ForwardingFileChannel
    {
        private final Path opened;
        /** Null when the file had not been changed yet at the open, for reading. */
        private final Inode inode;
        private final boolean append;

        Channel(FileChannel delegate, Path opened, Inode inode, boolean append)
        {
            super(delegate);
            this.opened = opened;
            this.inode = inode;
            this.append = append;
        }

        /** @return the name for the faults: the current one of the file, or the one it was opened with */
        private String file()
        {
            synchronized (CrashableFileSystem.this)
            {
                return name().toString();
            }
        }

        private Path name()
        {
            return inode == null || inode.path == null || files.get(opened) == inode ? opened : inode.path;
        }

        private long change(long position, Write write) throws IOException
        {
            synchronized (CrashableFileSystem.this)
            {
                noteChangeOutside(inode);
                inode.keepDurable();
                long written = write.apply();
                if (written > 0)
                    inode.changed(new Change(position, written));
                return written;
            }
        }

        /** Writes the bytes that the faults allow; as on a real disk, they can be less than those of the buffer. */
        private int write(ByteBuffer src, long position, Write write) throws IOException
        {
            int length = src.remaining();
            long growth = Math.min(length, Math.max(0, position + length - size()));
            int limit = src.limit();
            src.limit(src.position() + (int) faults.beforeWrite(file(), length, growth));
            try
            {
                return (int) change(position, write);
            }
            finally
            {
                src.limit(limit);
            }
        }

        @Override
        public int write(ByteBuffer src) throws IOException
        {
            return write(src, append ? size() : position(), () -> super.write(src));
        }

        @Override
        public int write(ByteBuffer src, long position) throws IOException
        {
            return write(src, position, () -> super.write(src, position));
        }

        @Override
        public long write(ByteBuffer[] srcs, int offset, int length)
        {
            throw new UnsupportedOperationException("ListenableFileSystem has no listener for gathering writes");
        }

        @Override
        public long transferFrom(ReadableByteChannel src, long position, long count) throws IOException
        {
            if (position > size())
                return 0;
            // the source can be a file of this file system, whose faults must not hold the monitor
            ByteBuffer buffer = ByteBuffer.allocate((int) Math.min(count, TRANSFER_BUFFER_SIZE));
            long transferred = 0;
            while (transferred < count)
            {
                buffer.clear().limit((int) Math.min(count - transferred, buffer.capacity()));
                if (src.read(buffer) <= 0)
                    break;
                buffer.flip();
                while (buffer.hasRemaining())
                    transferred += write(buffer, position + transferred);
            }
            return transferred;
        }

        @Override
        public FileChannel truncate(long size) throws IOException
        {
            String file = file();
            faults.beforeAccess(file);
            faults.afterFree(file, truncateTracked(size));
            return this;
        }

        /** @return the bytes that the file loses */
        private long truncateTracked(long size) throws IOException
        {
            synchronized (CrashableFileSystem.this)
            {
                long freed = Math.max(0, size() - size);
                // null on a channel for reading, which refuses the truncation
                if (inode != null)
                    noteChangeOutside(inode);
                if (freed > 0)
                    inode.keepDurable();
                super.truncate(size);
                // one that drops nothing can still set the time, as ftruncate does
                if (freed > 0)
                    inode.changed(new Change(size, Change.TRUNCATION));
                else if (inode.path != null)
                    inode.readAttributes();
                return freed;
            }
        }

        /** The real file is not synced: a real crash is not survived. */
        @Override
        public void force(boolean metaData) throws IOException
        {
            if (!isOpen())
                throw new ClosedChannelException();
            IOException failure = null;
            try
            {
                faults.beforeSync(file());
            }
            catch (IOException e)
            {
                failure = e;
            }
            synchronized (CrashableFileSystem.this)
            {
                Inode synced = inode != null ? inode : files.get(opened);
                if (synced != null && failure == null)
                {
                    noteChangeOutside(synced);
                    synced.sync();
                }
                else if (synced != null)
                    synced.failSync();
                if (failure == null)
                    syncDirectory(name().getParent(), false);
            }
            if (failure != null)
                throw failure;
        }

        @Override
        public int read(ByteBuffer dst) throws IOException
        {
            faults.beforeAccess(file());
            return super.read(dst);
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException
        {
            faults.beforeAccess(file());
            return super.read(dst, position);
        }

        @Override
        public long read(ByteBuffer[] dsts, int offset, int length) throws IOException
        {
            faults.beforeAccess(file());
            return super.read(dsts, offset, length);
        }

        @Override
        public long transferTo(long position, long count, WritableByteChannel target) throws IOException
        {
            faults.beforeAccess(file());
            return super.transferTo(position, count, target);
        }
    }

    /** Reports the free space that the faults leave. */
    private final class FaultyFileStore extends FileStore
    {
        private final FileStore delegate;
        private final String path;

        FaultyFileStore(FileStore delegate, String path)
        {
            this.delegate = delegate;
            this.path = path;
        }

        @Override
        public String name()
        {
            return delegate.name();
        }

        @Override
        public String type()
        {
            return delegate.type();
        }

        @Override
        public boolean isReadOnly()
        {
            return delegate.isReadOnly();
        }

        @Override
        public long getTotalSpace() throws IOException
        {
            return delegate.getTotalSpace();
        }

        @Override
        public long getUsableSpace() throws IOException
        {
            return faults.freeSpace(path, delegate.getUsableSpace());
        }

        @Override
        public long getUnallocatedSpace() throws IOException
        {
            return faults.freeSpace(path, delegate.getUnallocatedSpace());
        }

        @Override
        public boolean supportsFileAttributeView(Class<? extends FileAttributeView> type)
        {
            return delegate.supportsFileAttributeView(type);
        }

        @Override
        public boolean supportsFileAttributeView(String name)
        {
            return delegate.supportsFileAttributeView(name);
        }

        @Override
        public <V extends FileStoreAttributeView> V getFileStoreAttributeView(Class<V> type)
        {
            return delegate.getFileStoreAttributeView(type);
        }

        @Override
        public Object getAttribute(String attribute) throws IOException
        {
            return delegate.getAttribute(attribute);
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof FaultyFileStore && delegate.equals(((FaultyFileStore) other).delegate);
        }

        @Override
        public int hashCode()
        {
            return delegate.hashCode();
        }

        @Override
        public String toString()
        {
            return delegate.toString();
        }
    }
}
