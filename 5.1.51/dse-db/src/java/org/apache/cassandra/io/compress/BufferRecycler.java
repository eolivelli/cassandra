/**
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */
package org.apache.cassandra.io.compress;

import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * BufferRecycler allows for fast and GC-friendly allocation of data buffers used e.g. by compression.
 * When the client is done with the buffer, instead of dropping a reference to it and letting it be collected by GC,
 * it can call the recycle method in order to save it for the future use. This class takes care of eventually
 * releasing reference to the recycled buffer later, if it is not used for some time. A recycled buffer can be reused
 * by a different thread than the thread that created it.
 *
 * BufferRecycler shouldn't be used for very small buffers (e.g. < 1kB), because it incurs some CPU
 * overhead per each allocation which is probably bigger than calling ByteBuffer.allocateDirect.
 */
public final class BufferRecycler
{
    private static final Logger logger = LoggerFactory.getLogger(BufferRecycler.class);

    private final ConcurrentMap<Thread, CopyOnWriteArrayList<BufferHolder>> spareBuffers =
            new ConcurrentHashMap<Thread, CopyOnWriteArrayList<BufferHolder>>();

    // How many buffers to try when searching for a good buffer to return from allocate
    public static final int BUFFER_SEARCH_ITERATIONS = 32;

    // How many times larger can the returned buffer be than the required minimum capacity:
    public static final int BUFFER_SEARCH_SIZE_WINDOW = 4;

    // When allocating a new buffer, how many times larger it should be than requested:
    public static final float OVERALLOCATE = 1.1f;

    // How often to remove expired buffers, in ms:
    public static final int BUFFER_EXPIRING_THREAD_INTERVAL = 500;

    // How long to keep recycled buffers by default:
    public static final int DEFAULT_TTL = 100;

    public static final BufferRecycler instance = new BufferRecycler();

    private final BufferExpiringThread bufferExpiringThread;

    public BufferRecycler()
    {
        this.bufferExpiringThread = new BufferExpiringThread();
        this.bufferExpiringThread.start();
    }

    /**
     * Gets a direct byte buffer with desired minimum capacity. Buffer may be either brand new or refurbished.
     * Buffers are first searched in the thread local buffer pool, then in the pools of other threads.
     * This method is thread-safe.
     *
     * @param minCapacity minimum capacity of the buffer
     * @param type controls whether to allocate on heap or off heap
     * @return a byte buffer
     */
    public ByteBuffer allocate(int minCapacity, BufferType type)
    {
        BufferAllocator allocator = new BufferAllocator(minCapacity, type);
        ByteBuffer buffer = allocator.allocateFromLocalThread();
        if (buffer == null)
            buffer = allocator.allocateFromOtherThreads();
        if (buffer == null)
        {
            buffer = type.allocate((int)(minCapacity * OVERALLOCATE));
        }
        return buffer;
    }

    /**
     * Returns the buffer to the pool so it can be reused later by this thread or some other threads.
     * This method is thread-safe. Recycling a null buffer is a no-op.
     *
     * @param buffer buffer to be recycled
     */
    public void recycle(ByteBuffer buffer)
    {
        recycle(buffer, DEFAULT_TTL);
    }

    /**
     * Returns the buffer to the pool so it can be reused later by this thread or some other threads.
     * This method is thread-safe. Recycling a null buffer is a no-op.
     *
     * @param buffer buffer to be recycled
     * @param ttl time to live in milliseconds; after this time the buffer may be
     *            handed over to another thread or removed completely
     */
    public void recycle(ByteBuffer buffer, int ttl)
    {
        if (buffer != null)
        {
            buffer.rewind();
            buffer.limit(buffer.capacity());
            Thread thread = Thread.currentThread();
            Collection<BufferHolder> threadBuffers = getBuffers(thread);
            threadBuffers.add(new BufferHolder(buffer, ttl));
        }
    }

    /**
     * Terminates the background buffer expiring thread
     */
    public void shutdown()
    {
        bufferExpiringThread.terminate();
    }

    private CopyOnWriteArrayList<BufferHolder> getBuffers(Thread thread)
    {
        CopyOnWriteArrayList<BufferHolder> threadBuffers = spareBuffers.get(thread);
        if (threadBuffers == null)
        {
            threadBuffers = new CopyOnWriteArrayList<BufferHolder>();
            CopyOnWriteArrayList<BufferHolder> prevBuffers = spareBuffers.putIfAbsent(thread, threadBuffers);
            if (prevBuffers != null)
                threadBuffers = prevBuffers;
        }
        return threadBuffers;
    }

    private class BufferAllocator
    {
        private final int minCapacity;
        private final BufferType type;

        private BufferAllocator(int minCapacity, BufferType type)
        {
            this.minCapacity = minCapacity;
            this.type = type;
        }

        public ByteBuffer allocateFromLocalThread()
        {
            return allocateFromThread(Thread.currentThread(), true);
        }

        public ByteBuffer allocateFromOtherThreads()
        {
            Thread currentThread = Thread.currentThread();

            int bufferCounter = 0;
            for (Map.Entry<Thread, CopyOnWriteArrayList<BufferHolder>> e : spareBuffers.entrySet())
            {
                if (e.getKey() != currentThread)
                {
                    bufferCounter += e.getValue().size();
                    ByteBuffer buffer = allocateFromThread(e.getKey(), false);
                    if (buffer != null)
                        return buffer;
                }

                if (bufferCounter > BUFFER_SEARCH_ITERATIONS)
                    break;
            }
            return null;
        }

        private ByteBuffer allocateFromThread(Thread thread, boolean allowNonExpired)
        {
            CopyOnWriteArrayList<BufferHolder> buffers = getBuffers(thread);
            BufferHolder bh;
            do
                bh = findBuffer(buffers, allowNonExpired);
            while (bh != null && !buffers.remove(bh));

            return bh == null ? null : bh.buffer;
        }

        private BufferHolder findBuffer(Collection<BufferHolder> buffers, boolean allowNonExpired)
        {
            for (BufferHolder bh : buffers)
                if (bh.capacity >= minCapacity
                        && bh.capacity <= minCapacity * BUFFER_SEARCH_SIZE_WINDOW
                        && bh.getType() == type
                        && (allowNonExpired || bh.isExpired()))
                    return bh;
            return null;
        }
    }

    /**
     * Periodically scans the list of recycled buffers and removes the expired ones.
     */
    private class BufferExpiringThread extends Thread
    {
        public volatile boolean terminated = false;

        public BufferExpiringThread()
        {
            this.setDaemon(true);
            this.setName("buffer recycler @" + this.hashCode());
        }

        @Override
        public synchronized void run()
        {
            while (!terminated)
            {
                try
                {
                    for (Map.Entry<Thread, CopyOnWriteArrayList<BufferHolder>> e : spareBuffers.entrySet())
                    {
                        if (!e.getKey().isAlive())
                            spareBuffers.remove(e.getKey());
                        else
                            removeExpiredBuffers(e.getValue());
                    }
                    this.wait(BUFFER_EXPIRING_THREAD_INTERVAL);
                }
                catch (InterruptedException e)
                {
                    logger.info("Buffer recycler thread interrupted");
                }
            }
        }

        public synchronized void terminate()
        {
            this.terminated = true;
            this.notify();
        }

        private void removeExpiredBuffers(CopyOnWriteArrayList<BufferHolder> buffers)
        {
            ArrayList<BufferHolder> expiredBuffers = new ArrayList<BufferHolder>();
            for (BufferHolder bh : buffers)
                if (bh.isExpired())
                    expiredBuffers.add(bh);
            buffers.removeAll(expiredBuffers);
        }
    }

    /**
     * Extends ByteBuffer with information on time-to-live and creation time.
     */
    private final class BufferHolder
    {
        final ByteBuffer buffer;
        final int capacity;
        final long created;
        final int ttl;

        private BufferHolder(ByteBuffer buffer, int ttl)
        {
            this.buffer = buffer;
            this.capacity = buffer.capacity();
            this.created = System.currentTimeMillis();
            this.ttl = ttl;
        }

        public boolean isExpired()
        {
            return System.currentTimeMillis() - created > ttl;
        }

        public BufferType getType()
        {
            return buffer.isDirect() ? BufferType.OFF_HEAP : BufferType.ON_HEAP;
        }
    }
}
