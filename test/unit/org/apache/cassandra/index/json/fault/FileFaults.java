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
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * The faults of the files of a {@link FaultyFileSystem}. The filters receive the absolute path of the file, or of the
 * directory when a directory is synced, listed or created.
 */
public final class FileFaults
{
    private enum Kind
    {
        WRITE, SYNC, SPACE, ALL
    }

    private final List<Rule> rules = new CopyOnWriteArrayList<>();

    private static final class Rule
    {
        final Predicate<String> files;
        final Kind kind;
        /** The bytes that can still be written, for {@link Kind#SPACE}. */
        final AtomicLong free;
        final Fault fault;

        Rule(Predicate<String> files, Kind kind, long free, Fault fault)
        {
            this.files = files;
            this.kind = kind;
            this.free = new AtomicLong(free);
            this.fault = fault;
        }
    }

    /** Every write fails, and writes nothing. */
    public Fault failWrites(Predicate<String> files)
    {
        return add(files, Kind.WRITE, 0, "Failed write", fault -> { throw new IOException("Input/output error"); });
    }

    /**
     * Every sync fails. As the page cache of Linux does, the file forgets that it has something to write: what was not
     * synced is never durable, even if a later sync succeeds, unless it is written again. A failed sync of a directory
     * can be tried again.
     */
    public Fault failSyncs(Predicate<String> files)
    {
        return add(files, Kind.SYNC, 0, "Failed sync", fault -> { throw new IOException("Input/output error"); });
    }

    /**
     * The disk is full after {@code free} more bytes. As on a real disk, the write that does not fit writes what fits
     * and the next one fails. Truncating or deleting a file gives its space back. The file store of a path that the
     * filter accepts reports the space that is left.
     */
    public Fault fillDisk(Predicate<String> files, long free)
    {
        return add(files, Kind.SPACE, free, "Full disk", fault -> { throw new IOException("No space left on device"); });
    }

    /**
     * No operation on the files returns until the fault is closed; then it goes on. Only reading the attributes of a
     * file, and what is mapped already, do not block.
     */
    public Fault blockDisk(Predicate<String> files)
    {
        return add(files, Kind.ALL, 0, "Stuck disk", Fault::hold);
    }

    /** What a test does before an operation on a file, which fails when it throws. */
    public interface Action
    {
        void run() throws IOException;
    }

    /**
     * Runs the action before each operation on the files, on the thread that does it; it may take the image of a crash
     * or arm another fault, and the operation fails with what it throws.
     */
    public Fault beforeEachOperation(Predicate<String> files, Action action)
    {
        return add(files, Kind.ALL, 0, "Action before each operation", fault -> action.run());
    }

    /**
     * Applies the faults to a write.
     *
     * @param growth how many of the bytes extend the file: only these need space
     * @return how many of the bytes can be written, at least one unless {@code bytes} is 0
     */
    long beforeWrite(String file, long bytes, long growth) throws IOException
    {
        beforeAccess(file);
        long allowed = bytes;
        for (Rule rule : rules)
        {
            if (bytes == 0 || !applies(rule, file))
                continue;
            if (rule.kind == Kind.WRITE)
                rule.fault.apply();
            if (rule.kind == Kind.SPACE)
            {
                long inPlace = bytes - growth;
                long wanted = Math.max(0, allowed - inPlace);
                long fits = Math.min(wanted, rule.free.getAndUpdate(free -> free - Math.min(wanted, free)));
                allowed = Math.min(allowed, inPlace + fits);
                if (allowed == 0)
                    rule.fault.apply();
            }
        }
        return allowed;
    }

    /** Applies the faults to a sync. */
    void beforeSync(String file) throws IOException
    {
        beforeAccess(file);
        for (Rule rule : rules)
        {
            if (rule.kind == Kind.SYNC && applies(rule, file))
                rule.fault.apply();
        }
    }

    /** Applies the faults to any other operation. */
    void beforeAccess(String file) throws IOException
    {
        for (Rule rule : rules)
        {
            if (rule.kind == Kind.ALL && applies(rule, file))
                rule.fault.apply();
        }
    }

    void afterFree(String file, long bytes)
    {
        for (Rule rule : rules)
        {
            if (rule.kind == Kind.SPACE && applies(rule, file))
                rule.free.addAndGet(bytes);
        }
    }

    /** @return the free space that the file store of a path reports */
    long freeSpace(String file, long real)
    {
        long free = real;
        for (Rule rule : rules)
        {
            if (rule.kind == Kind.SPACE && applies(rule, file))
                free = Math.min(free, rule.free.get());
        }
        return free;
    }

    private Fault add(Predicate<String> files, Kind kind, long free, String description, Fault.Effect effect)
    {
        rules.removeIf(rule -> rule.fault.isClosed());
        Fault fault = new Fault(description, effect);
        rules.add(new Rule(files, kind, free, fault));
        return fault;
    }

    private static boolean applies(Rule rule, String file)
    {
        return !rule.fault.isClosed() && rule.files.test(file);
    }
}
