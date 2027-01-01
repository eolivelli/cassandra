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
package org.apache.cassandra.index.json.vector;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The heap of the recent graphs of a node, those of every store and those that only an old view still uses. Nothing
 * waits here: {@link VectorBuilds} inserts no vector, and freezes the largest graph, by what it says.
 */
public final class RecentSpace
{
    private final long capacity;
    private final AtomicLong used = new AtomicLong();
    /** Told that heap was given back. */
    private volatile Runnable listener = () -> {};

    public RecentSpace(long capacity)
    {
        this.capacity = capacity;
    }

    void setListener(Runnable listener)
    {
        this.listener = listener;
    }

    long capacity()
    {
        return capacity;
    }

    public long used()
    {
        return used.get();
    }

    boolean isFull()
    {
        return used.get() >= capacity;
    }

    void take(long bytes)
    {
        used.addAndGet(bytes);
    }

    void giveBack(long bytes)
    {
        used.addAndGet(-bytes);
        listener.run();
    }
}
