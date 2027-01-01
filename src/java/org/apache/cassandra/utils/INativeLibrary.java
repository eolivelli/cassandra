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
package org.apache.cassandra.utils;

import java.io.FileDescriptor;
import java.nio.MappedByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.FileChannel;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.util.File;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_NATIVE_LIBRARY;

public interface INativeLibrary
{
    static final Logger logger = LoggerFactory.getLogger(INativeLibrary.class);

    INativeLibrary instance = !CUSTOM_NATIVE_LIBRARY.isPresent()
                             ? new NativeLibrary()
                             : FBUtilities.construct(CUSTOM_NATIVE_LIBRARY.getString(), "native library");

    public enum OSType
    {
        LINUX,
        MAC,
        WINDOWS,
        AIX,
        OTHER;
    }

    /**
     * The outcome of {@link #tryMlock}. Only {@link #LOCKED} means that the range is locked.
     */
    public enum MlockResult
    {
        LOCKED,
        /**
         * ENOMEM: the range does not fit in RLIMIT_MEMLOCK, a part of it is not mapped or cannot be read from its file
         * (past its end, or a read error), or the process has as many mappings as vm.max_map_count allows, since
         * locking a part of a mapping splits it
         */
        LIMIT_OR_UNMAPPED,
        /**
         * EPERM: the process may not lock memory (RLIMIT_MEMLOCK is 0)
         */
        NOT_PERMITTED,
        /**
         * EAGAIN: the system could not lock all the pages, for instance because it has not enough free memory; on
         * macOS also when the limit is reached
         */
        TRY_AGAIN,
        /**
         * any other error of the system
         */
        FAILED,
        /**
         * the native call is not available
         */
        UNSUPPORTED;
    }

    /**
     * @return true if current OS type is same the provided type
     */
    boolean isOS(INativeLibrary.OSType type);

    /**
     * Checks if the library has been successfully linked.
     * @return {@code true} if the library has been successfully linked, {@code false} otherwise.
     */
    boolean isAvailable();

    /**
     * @return true if jna memory is lockable
     */
    boolean jnaMemoryLockable();

    /**
     * try to lock JVM memory to avoid memory being swapped out
     */
    void tryMlockall();

    /**
     * Try to lock a mapped range in memory. It reads the pages that are not in memory yet, blocks until all of them
     * are, and cannot be interrupted.
     * <p>
     * Other threads cannot map or unmap memory meanwhile, for instance to open an sstable: on Linux, hundreds of
     * milliseconds for 2 GiB that are already in the page cache, 10 to 20 ms for 16 MiB. Lock a large range in pieces
     * of about 16 MiB, never on a thread that serves requests nor while holding a lock.
     * <p>
     * The system locks whole pages. Linux does not count how many times a page was locked, so one unlock is enough;
     * macOS does. Lock a range once, and do not lock overlapping ranges. Unmapping a range unlocks it.
     *
     * @param address start of the range, not necessarily at a page boundary
     * @param length length of the range in bytes; an empty range is reported as locked without a native call
     * @return whether the range is locked, or why not. After a failure of the native call the pages of the range are
     * unlocked, also those that an earlier call had locked, up to the first page that is not mapped.
     * @throws IllegalArgumentException if the length is negative
     */
    MlockResult tryMlock(long address, long length);

    /**
     * Try to unlock a mapped range, which may be locked or not. The range must still be mapped, otherwise this can
     * unlock what was mapped at the same address afterwards.
     * <p>
     * Other threads cannot map or unmap memory meanwhile, as in {@link #tryMlock}: unlock a large range in pieces of
     * about 16 MiB, never on a thread that serves requests nor while holding a lock.
     *
     * @param address start of the range, not necessarily at a page boundary
     * @param length length of the range in bytes; true is returned for an empty range without a native call
     * @return true if the range was unlocked or was not locked, false if the native call failed or is not available
     * @throws IllegalArgumentException if the length is negative
     */
    boolean tryMunlock(long address, long length);

    /**
     * try to advice OS to to free cached pages associated with the specified region.
     */
    void trySkipCache(File f, long offset, long len);

    /**
     * try to advice OS to to free cached pages associated with the specified region.
     */
    void trySkipCache(int fd, long offset, long len, String fileName);

    /**
     * try to advice OS to to free cached pages associated with the specified region.
     */
    void trySkipCache(int fd, long offset, int len, String fileName);

    /**
     * advise the OS to expect random i/o performed against the mapped address
     */
    void adviseRandom(MappedByteBuffer buffer, long len, String s);

    /**
     * execute OS file control command
     */
    int tryFcntl(int fd, int command, int flags);

    /**
     * try to open given directory
     */
    int tryOpenDirectory(File path);

    /**
     * try to open given directory
     */
    int tryOpenDirectory(String path);

    /**
     * try fsync on given file
     */
    void trySync(int fd);

    /**
     * try to close given file
     */
    void tryCloseFD(int fd);

    /**
     * @return file descriptor for given async channel
     */
    int getfd(AsynchronousFileChannel channel);

    /**
     * @return file descriptor for given async channel
     */
    FileDescriptor getFileDescriptor(AsynchronousFileChannel channel);

    /**
     * @return file descriptor for given channel
     */
    int getfd(FileChannel channel);

    /**
     * @return file descriptor for given channel
     */
    @Nullable
    FileDescriptor getFileDescriptor(FileChannel channel);

    /**
     * Get system file descriptor from FileDescriptor object.
     * @param descriptor - FileDescriptor objec to get fd from
     * @return file descriptor, -1 or error
     */
    int getfd(FileDescriptor descriptor);

    /**
     * @return the PID of the JVM or -1 if we failed to get the PID
     */
    long getProcessID();
}
