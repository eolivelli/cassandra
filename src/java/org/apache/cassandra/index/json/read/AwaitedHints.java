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

package org.apache.cassandra.index.json.read;

import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.hints.HintVerbHandler;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.concurrent.ScheduledExecutors.scheduledFastTasks;

/**
 * Whether this node waits for the hints of old writes, as after a time when it was down. Its tables lack the rows of
 * these hints, and so do their indexes: the sorts and the counts, which search one replica of each range, are for the
 * others then.
 * <p>
 * The wait starts with the node, or with an old hint. Nobody tells which hint is the last one, so it ends when no old
 * hint has come for some time. It is about the whole node, since the hints of its tables come together. After
 * {@code json_index.search_returning_node_after} the node is searched whether the wait has ended or not.
 * <p>
 * The hints that no node sends are not waited for: the nodes that have them are down or paused, or send those of
 * others first, as each sends to {@code max_hints_delivery_threads} nodes at once.
 */
public final class AwaitedHints
{
    /**
     * The age from which a hint is of an old write, as the hints for a node that was away. A write that only timed out
     * leaves a hint too, on a node that has never been down, and must not take it out of the searches. That hint is
     * younger in general: the node that holds it closes its file and sends it in two runs of a task that runs every 10
     * seconds, so within about 30 seconds of the write. The rest allows for clocks that differ and for a page that is
     * sent again. A hint can also be old on a node that was not away: when it waited behind those of others, when it
     * is of a batch replayed late, or when a former replica passes it on.
     */
    @VisibleForTesting
    static final long OLD_HINT_MS = TimeUnit.SECONDS.toMillis(60);

    /**
     * The least time without an old hint after which none is waited for. The first ones come within about 30 seconds,
     * once the others see that the node is up, and those of a page that failed as late after it.
     */
    @VisibleForTesting
    static final long MIN_QUIET_MS = TimeUnit.SECONDS.toMillis(60);

    /** What a node sends before it waits for the acknowledgements: the size of a page of the hints files. */
    private static final int HINTS_PAGE_BYTES = 512 * 1024;

    private static final long CHECK_INTERVAL_MS = 1000;

    private static final Logger logger = LoggerFactory.getLogger(AwaitedHints.class);

    @Nullable
    private static volatile AwaitedHints node;

    private final Clock clock;
    private final BooleanSupplier isUp;
    /** The wait, null when there is none. Changed by the synchronized methods, and read by each search. */
    @Nullable
    private volatile Wait wait;
    /** When the last old hint came, or the wait started. Guarded by this. */
    private long lastNanos;
    /** Whether the log has the start of the wait and not yet its end. Guarded by this. */
    private boolean isEndToBeLogged;
    /** Why the wait started. Guarded by this. */
    private String reason;

    private static final class Wait
    {
        final long startNanos;
        final long startMs;

        Wait(Clock clock)
        {
            this.startNanos = clock.nanoTime();
            this.startMs = clock.currentTimeMillis();
        }
    }

    /**
     * @param isUp whether the others can send hints to this node
     */
    @VisibleForTesting
    AwaitedHints(Clock clock, BooleanSupplier isUp)
    {
        this.clock = clock;
        this.isUp = isUp;
    }

    /**
     * Watches the hints of this node from now on.
     *
     * @return the same for each call
     */
    static synchronized AwaitedHints install()
    {
        if (node != null)
            return node;
        AwaitedHints installed = new AwaitedHints(Clock.Global.clock(), AwaitedHints::isNodeUp);
        // nobody has hints for a node that has not joined before: it gets the rows and the writes of its ranges
        if (!StorageService.instance.isInitialized() && SystemKeyspace.bootstrapComplete())
            installed.nodeStarts();
        HintVerbHandler.addListener(installed::received);
        scheduledFastTasks.scheduleWithFixedDelay(installed::check, CHECK_INTERVAL_MS, CHECK_INTERVAL_MS,
                                                  TimeUnit.MILLISECONDS);
        node = installed;
        return installed;
    }

    /** Not without gossip, nor before the node joins the ring: the others send it no hint then. */
    private static boolean isNodeUp()
    {
        StorageService node = StorageService.instance;
        return node.isInitialized() && node.isGossipActive() && node.hasJoined();
    }

    /**
     * @return the time in milliseconds since which this node waits for hints, null when the sorts and the counts of
     * the tables of the keyspace search it
     */
    @Nullable
    public static Long ofNodeSince(Keyspace keyspace)
    {
        AwaitedHints hints = node;
        return hints == null ? null : hints.since(keyspace);
    }

    /**
     * @return whether another replica is to be searched for the tables of the keyspace
     */
    boolean isAwaited(Keyspace keyspace)
    {
        return since(keyspace) != null;
    }

    @Nullable
    private Long since(Keyspace keyspace)
    {
        Wait current = wait;
        if (current == null || clock.nanoTime() - current.startNanos >= limitNanos())
            return null;
        // the write of a row without another replica fails while this node is down, but at the level ANY
        return keyspace.getReplicationStrategy().getReplicationFactor().allReplicas == 1 ? null : current.startMs;
    }

    @VisibleForTesting
    synchronized void nodeStarts()
    {
        start("it has just started");
    }

    /**
     * @param creationMs when the write of a hint for this node was made
     */
    @VisibleForTesting
    void received(long creationMs)
    {
        if (clock.currentTimeMillis() - creationMs >= OLD_HINT_MS)
            receivedOldHint();
    }

    private synchronized void receivedOldHint()
    {
        if (wait == null)
            start("it receives hints of old writes");
        lastNanos = clock.nanoTime();
    }

    private void start(String reason)
    {
        wait = new Wait(clock);
        lastNanos = wait.startNanos;
        this.reason = reason;
        if (limitNanos() > 0)
            logStart();
    }

    private void logStart()
    {
        isEndToBeLogged = true;
        logger.info("The sorts and the counts of the JSON indexes search other replicas than this node until its " +
                    "hints are delivered, for {} at most: {}", limit(), reason);
    }

    /**
     * Ends the wait when it is time, and logs that the limit is over or was raised.
     */
    @VisibleForTesting
    synchronized void check()
    {
        if (wait == null)
            return;
        if (!isUp.getAsBoolean())
        {
            wait = new Wait(clock);
            lastNanos = wait.startNanos;
            return;
        }
        long now = clock.nanoTime();
        long quietMs = quietMs();
        if (now - lastNanos >= TimeUnit.MILLISECONDS.toNanos(quietMs))
        {
            wait = null;
            logEnd("no hint of an old write has come for " + TimeUnit.MILLISECONDS.toSeconds(quietMs) + " seconds. " +
                   "Others can still have some, see nodetool listpendinghints on them");
        }
        else if (now - wait.startNanos >= limitNanos())
        {
            logEnd("json_index.search_returning_node_after (" + limit() + ") is over, and hints can still come");
        }
        else if (!isEndToBeLogged)
        {
            logStart();
        }
    }

    private void logEnd(String reason)
    {
        if (isEndToBeLogged)
            logger.info("The sorts and the counts of the JSON indexes search this node again: {}", reason);
        isEndToBeLogged = false;
    }

    private static Object limit()
    {
        return DatabaseDescriptor.getRawConfig().json_index.search_returning_node_after;
    }

    private static long limitNanos()
    {
        return DatabaseDescriptor.getRawConfig().json_index.search_returning_node_after.to(TimeUnit.NANOSECONDS);
    }

    private static long quietMs()
    {
        return quietMs(DatabaseDescriptor.getHintedHandoffThrottleInKiB(),
                       StorageService.instance.getTokenMetadata().getSizeOfAllEndpoints());
    }

    /**
     * Each other node has its part of the throttle, and sends a page when the one before is acknowledged.
     *
     * @return how long no old hint comes before none is waited for: twice what a page takes, or more
     */
    @VisibleForTesting
    static long quietMs(int throttleInKiB, int nodes)
    {
        // no throttle
        if (throttleInKiB == 0)
            return MIN_QUIET_MS;
        double bytesPerMs = throttleInKiB * 1024.0 / Math.max(1, nodes - 1) / 1000;
        return Math.max(MIN_QUIET_MS, Math.round(2 * HINTS_PAGE_BYTES / bytesPerMs));
    }
}
