/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cassandra.utils;


import java.io.FileDescriptor;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.sun.jna.Native;
import com.sun.jna.Pointer;

import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.INativeLibrary.MlockResult;
import org.apache.cassandra.utils.NativeLibraryWrapper.NativeError;
import org.apache.cassandra.utils.memory.MemoryUtil;

public class NativeLibraryTest
{
    private static final int EPERM = 1;
    private static final int ENOMEM = 12;
    private static final int EINVAL = 22;
    private static final int CAP_IPC_LOCK = 14;
    private static final int PAGE_SIZE = MemoryUtil.pageSize();

    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.toolInitialization();
    }

    @Test
    public void testIsOs()
    {
        Assert.assertTrue(Arrays.stream(INativeLibrary.OSType.values()).anyMatch(INativeLibrary.instance::isOS));
    }

    @Test
    public void testIsAvailable()
    {
        Assert.assertTrue(INativeLibrary.instance.isAvailable());
    }

    @Test
    public void testGetfdForAsynchronousFileChannel() throws IOException
    {
        File file = FileUtils.createDeletableTempFile("testSkipCache", "get_fd_async");

        try (AsynchronousFileChannel channel = AsynchronousFileChannel.open(file.toPath()))
        {
            Assert.assertTrue(INativeLibrary.instance.getfd(channel) > 0);

            FileDescriptor fileDescriptor = INativeLibrary.instance.getFileDescriptor(channel);
            Assert.assertNotNull(fileDescriptor);
            Assert.assertEquals(INativeLibrary.instance.getfd(channel), INativeLibrary.instance.getfd(fileDescriptor));
        }
    }

    @Test
    public void testGetfdForFileChannel() throws IOException
    {
        File file = FileUtils.createDeletableTempFile("testSkipCache", "get_fd");

        try (FileChannel channel = FileChannel.open(file.toPath()))
        {
            Assert.assertTrue(INativeLibrary.instance.getfd(channel) > 0);

            FileDescriptor fileDescriptor = INativeLibrary.instance.getFileDescriptor(channel);
            Assert.assertNotNull(fileDescriptor);
            Assert.assertEquals(INativeLibrary.instance.getfd(channel), INativeLibrary.instance.getfd(fileDescriptor));
        }
    }

    @Test
    public void testInvalidFileDescriptor()
    {
        Assert.assertEquals(-1, INativeLibrary.instance.getfd((FileDescriptor) null));
    }

    @Test
    public void testTryFcntlWithIllegalArgument()
    {
        int invalidFd = 199991;
        Assert.assertEquals(-1, INativeLibrary.instance.tryFcntl(invalidFd, -1, -1));
    }

    @Test
    public void testOpenDirectory()
    {
        File file = FileUtils.createDeletableTempFile("testOpenDirectory", "1");

        int fd = INativeLibrary.instance.tryOpenDirectory(file.parent());
        INativeLibrary.instance.tryCloseFD(fd);
    }

    @Test
    public void testOpenDirectoryWithIllegalArgument()
    {
        File file = FileUtils.createDeletableTempFile("testOpenDirectoryWithIllegalArgument", "1");
        Assert.assertEquals(-1, INativeLibrary.instance.tryOpenDirectory(file.resolve("no_existing")));
    }

    @Test
    public void testTrySyncWithIllegalArgument()
    {
        INativeLibrary.instance.trySync(-1);

        int invalidFd = 199991;
        Assert.assertThrows(FSWriteError.class, () -> INativeLibrary.instance.trySync(invalidFd));
    }

    @Test
    public void testTryCloseFDWithIllegalArgument()
    {
        INativeLibrary.instance.tryCloseFD(-1);

        int invalidFd = 199991;
        Assert.assertThrows(FSWriteError.class, () -> INativeLibrary.instance.tryCloseFD(invalidFd));
    }

    @Test
    public void testSkipCache()
    {
        File file = FileUtils.createDeletableTempFile("testSkipCache", "1");

        INativeLibrary.instance.trySkipCache(file, 0, 0);
        INativeLibrary.instance.trySkipCache(file.resolve("no_existing"), 0, 0);

        // non-existing FD
        INativeLibrary.instance.trySkipCache(-1, 0, 0L, "non-existing file");
        INativeLibrary.instance.trySkipCache(-1, 0, 0, "non-existing file");
    }

    @Test
    public void getPid()
    {
        long pid = INativeLibrary.instance.getProcessID();
        Assert.assertTrue(pid > 0);
    }

    @Test
    public void testMlockAndMunlock() throws IOException
    {
        assumeLockable(4 * PAGE_SIZE);
        MappedByteBuffer buffer = map(8 * PAGE_SIZE);
        try
        {
            long address = address(buffer);
            long before = lockedBytes();

            Assert.assertEquals(MlockResult.LOCKED,
                                INativeLibrary.instance.tryMlock(address + PAGE_SIZE, 4 * PAGE_SIZE));
            Assert.assertEquals(before + 4 * PAGE_SIZE, lockedBytes());

            // a second lock of the same range is undone by one unlock
            Assert.assertEquals(MlockResult.LOCKED,
                                INativeLibrary.instance.tryMlock(address + PAGE_SIZE, 4 * PAGE_SIZE));
            Assert.assertEquals(before + 4 * PAGE_SIZE, lockedBytes());

            Assert.assertTrue(INativeLibrary.instance.tryMunlock(address + PAGE_SIZE, 4 * PAGE_SIZE));
            Assert.assertEquals(before, lockedBytes());
        }
        finally
        {
            FileUtils.clean(buffer);
        }
    }

    @Test
    public void testMlockOfUnalignedRange() throws IOException
    {
        assumeLockable(2 * PAGE_SIZE);
        MappedByteBuffer buffer = map(4 * PAGE_SIZE);
        try
        {
            // the last byte of the second page and the first one of the third
            long address = address(buffer) + 2 * PAGE_SIZE - 1;
            long before = lockedBytes();

            Assert.assertEquals(MlockResult.LOCKED, INativeLibrary.instance.tryMlock(address, 2));
            Assert.assertEquals(before + 2 * PAGE_SIZE, lockedBytes());

            Assert.assertTrue(INativeLibrary.instance.tryMunlock(address, 2));
            Assert.assertEquals(before, lockedBytes());
        }
        finally
        {
            FileUtils.clean(buffer);
        }
    }

    @Test
    public void testMlockOfEmptyRange() throws IOException
    {
        assumeLinux();
        MappedByteBuffer buffer = map(PAGE_SIZE);
        try
        {
            long before = lockedBytes();

            // without a special case, the system would lock the page of an address that is not at a page boundary
            Assert.assertEquals(MlockResult.LOCKED, INativeLibrary.instance.tryMlock(address(buffer) + 1, 0));
            Assert.assertEquals(before, lockedBytes());
            Assert.assertTrue(INativeLibrary.instance.tryMunlock(address(buffer) + 1, 0));
        }
        finally
        {
            FileUtils.clean(buffer);
        }
    }

    @Test
    public void testMlockOfNegativeLength()
    {
        Assert.assertThrows(IllegalArgumentException.class, () -> INativeLibrary.instance.tryMlock(PAGE_SIZE, -1));
        Assert.assertThrows(IllegalArgumentException.class, () -> INativeLibrary.instance.tryMunlock(PAGE_SIZE, -1));
    }

    @Test
    public void testMlockOverTheLimit() throws IOException
    {
        assumeLinux();
        Assume.assumeFalse("The limit does not apply to this process", canExceedLimit());
        long limit = lockLimit();
        Assume.assumeTrue("The limit is 0 or too high: " + limit, limit > 0 && limit <= 1 << 30);
        MappedByteBuffer buffer = map(limit + PAGE_SIZE);
        try
        {
            long before = lockedBytes();

            Assert.assertEquals(MlockResult.LIMIT_OR_UNMAPPED,
                                INativeLibrary.instance.tryMlock(address(buffer), limit + PAGE_SIZE));
            Assert.assertEquals(before, lockedBytes());
        }
        finally
        {
            FileUtils.clean(buffer);
        }
    }

    @Test
    public void testMlockNotPermitted() throws IOException
    {
        assumeLinux();
        Assume.assumeFalse("The limit does not apply to this process", canExceedLimit());
        Assume.assumeTrue("The limit is not 0", lockLimit() == 0);
        MappedByteBuffer buffer = map(PAGE_SIZE);
        try
        {
            Assert.assertEquals(MlockResult.NOT_PERMITTED,
                                INativeLibrary.instance.tryMlock(address(buffer), PAGE_SIZE));
        }
        finally
        {
            FileUtils.clean(buffer);
        }
    }

    @Test
    public void testFailedMlockLeavesNothingLocked() throws IOException
    {
        assumeLockable(4 * PAGE_SIZE);
        File file = FileUtils.createDeletableTempFile("testMlock", "truncated");
        try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.READ, StandardOpenOption.WRITE))
        {
            MappedByteBuffer buffer = channel.map(FileChannel.MapMode.READ_WRITE, 0, 4 * PAGE_SIZE);
            try
            {
                long before = lockedBytes();
                // the system marks the whole range as locked before it finds that it cannot read the pages past the end
                channel.truncate(PAGE_SIZE);

                Assert.assertEquals(MlockResult.LIMIT_OR_UNMAPPED,
                                    INativeLibrary.instance.tryMlock(address(buffer), 4 * PAGE_SIZE));
                Assert.assertEquals(before, lockedBytes());
            }
            finally
            {
                FileUtils.clean(buffer);
            }
        }
    }

    @Test
    public void testMunlockOfUnlockedRange() throws IOException
    {
        assumeLinux();
        MappedByteBuffer buffer = map(2 * PAGE_SIZE);
        try
        {
            long before = lockedBytes();

            Assert.assertTrue(INativeLibrary.instance.tryMunlock(address(buffer), 2 * PAGE_SIZE));
            Assert.assertEquals(before, lockedBytes());
        }
        finally
        {
            FileUtils.clean(buffer);
        }
    }

    @Test
    public void testMlockOfUnmappedAddress() throws IOException
    {
        assumeLockable(PAGE_SIZE);
        long before = lockedBytes();

        // nothing is mapped in the first page; the system checks its mappings and does not access the address
        Assert.assertEquals(MlockResult.LIMIT_OR_UNMAPPED, INativeLibrary.instance.tryMlock(0, PAGE_SIZE));
        Assert.assertFalse(INativeLibrary.instance.tryMunlock(0, PAGE_SIZE));
        Assert.assertEquals(before, lockedBytes());
    }

    @Test
    public void testMlockFailures() throws NativeError
    {
        int eagain = INativeLibrary.instance.isOS(INativeLibrary.OSType.MAC) ? 35 : 11;

        assertMlockFailure(ENOMEM, MlockResult.LIMIT_OR_UNMAPPED);
        assertMlockFailure(EPERM, MlockResult.NOT_PERMITTED);
        assertMlockFailure(eagain, MlockResult.TRY_AGAIN);
        assertMlockFailure(EINVAL, MlockResult.FAILED);
    }

    /**
     * Checks the result, that the range is unlocked after the failure, and that only the first failure is logged.
     */
    private static void assertMlockFailure(int errno, MlockResult expected) throws NativeError
    {
        NativeLibraryWrapper wrapper = Mockito.mock(NativeLibraryWrapper.class);
        NativeError error = new NativeError("stubbed mlock error " + errno, errno);
        Mockito.when(wrapper.callMlock(Mockito.any(), Mockito.anyLong())).thenThrow(error);
        Mockito.when(wrapper.callMunlock(Mockito.any(), Mockito.anyLong())).thenThrow(error);
        NativeLibrary library = new NativeLibrary(wrapper);

        assertLoggedOnce("Unable to lock", error, () -> {
            Assert.assertEquals(expected, library.tryMlock(3 * 4096 + 10, 100));
            Assert.assertEquals(expected, library.tryMlock(3 * 4096 + 10, 100));
        });

        InOrder inOrder = Mockito.inOrder(wrapper);
        inOrder.verify(wrapper).callMlock(new Pointer(3 * 4096), 110);
        inOrder.verify(wrapper).callMunlock(new Pointer(3 * 4096), 110);
    }

    private static void assertLoggedOnce(String prefix, NativeError error, Runnable calls)
    {
        // what earlier tests of this JVM logged must not hide the messages
        NoSpamLogger.clearWrappedLoggersForTest();
        Logger logger = (Logger) LoggerFactory.getLogger(NativeLibrary.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            calls.run();
        }
        finally
        {
            logger.detachAppender(appender);
        }
        Assert.assertEquals(1, appender.list.stream()
                                            .filter(event -> event.getLevel() == Level.WARN)
                                            .filter(event -> event.getFormattedMessage().startsWith(prefix))
                                            .filter(event -> event.getFormattedMessage().contains(error.getMessage()))
                                            .count());
    }

    @Test
    public void testMunlockFailure() throws NativeError
    {
        NativeLibraryWrapper wrapper = Mockito.mock(NativeLibraryWrapper.class);
        NativeError error = new NativeError("stubbed munlock error", ENOMEM);
        Mockito.when(wrapper.callMunlock(Mockito.any(), Mockito.anyLong())).thenThrow(error);

        NativeLibrary library = new NativeLibrary(wrapper);

        assertLoggedOnce("Unable to unlock", error, () -> {
            Assert.assertFalse(library.tryMunlock(4096, 100));
            Assert.assertFalse(library.tryMunlock(4096, 100));
        });
    }

    @Test
    public void testMlockWithoutNativeCall()
    {
        // the wrapper for Windows links none of the calls of the C library
        NativeLibrary library = new NativeLibrary(new NativeLibraryWindows());

        Assert.assertEquals(MlockResult.UNSUPPORTED, library.tryMlock(4096, 100));
        Assert.assertFalse(library.tryMunlock(4096, 100));
    }

    private static MappedByteBuffer map(long size) throws IOException
    {
        File file = FileUtils.createDeletableTempFile("testMlock", "mapped");
        try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.READ, StandardOpenOption.WRITE))
        {
            channel.write(ByteBuffer.allocate(1), size - 1);
            return channel.map(FileChannel.MapMode.READ_ONLY, 0, size);
        }
    }

    private static long address(MappedByteBuffer buffer)
    {
        return Pointer.nativeValue(Native.getDirectBufferPointer(buffer));
    }

    private static void assumeLinux()
    {
        Assume.assumeTrue(INativeLibrary.instance.isOS(INativeLibrary.OSType.LINUX));
    }

    private static void assumeLockable(long bytes) throws IOException
    {
        assumeLinux();
        Assume.assumeTrue("The limit is too low", canExceedLimit() || lockLimit() - lockedBytes() >= bytes);
    }

    private static boolean canExceedLimit() throws IOException
    {
        // the system wants the capability in the initial user namespace, and CapEff is that of the current one
        String uidMap = Files.readString(Paths.get("/proc/self/uid_map")).trim();
        if (!uidMap.matches("0\\s+0\\s+4294967295"))
            return false;

        long capabilities = Long.parseUnsignedLong(procValue("status", "CapEff:"), 16);
        return (capabilities & (1L << CAP_IPC_LOCK)) != 0;
    }

    /**
     * @return the soft limit of the memory that this process can lock, in bytes
     */
    private static long lockLimit() throws IOException
    {
        String limit = procValue("limits", "Max locked memory");
        return limit.equals("unlimited") ? Long.MAX_VALUE : Long.parseLong(limit);
    }

    private static long lockedBytes() throws IOException
    {
        return Long.parseLong(procValue("status", "VmLck:")) * 1024;
    }

    /**
     * @return the first value after the given name in a file of /proc/self
     */
    private static String procValue(String file, String name) throws IOException
    {
        Path path = Paths.get("/proc/self", file);
        for (String line : Files.readAllLines(path))
        {
            if (line.startsWith(name))
                return line.substring(name.length()).trim().split("\\s+")[0];
        }
        throw new AssertionError(name + " not found in " + path);
    }
}
