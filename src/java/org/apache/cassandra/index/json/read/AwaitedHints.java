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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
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
import org.apache.cassandra.hints.HintsService.HeldHints;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.concurrent.ScheduledExecutors.scheduledFastTasks;

/**
 * Whether this node waits for the hints of old writes, as after a time when it was down. Its tables lack the rows of
 * these hints, and so do their indexes: the sorts and the counts, which search one replica of each range, are for the
 * others then.
 * <p>
 * The wait starts with the node, or with an old hint. The node asks each other one whether it holds hints for it, and
 * the wait ends when all have said in one round that they hold none, and no old hint has come since. It is about the
 * whole node, since the hints of its tables come together. After {@code json_index.search_returning_node_after} the
 * node is searched whether the wait has ended or not.
 * <p>
 * A node that cannot be asked, as it is down or of an older release, counts as one without hints when no old hint has
 * come for some time, but not when it went down after it said that it holds some. One that does not answer never does.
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
     * The least time without an old hint after which none is expected of the nodes that cannot be asked. The first ones
     * come within about 30 seconds, once the others see that the node is up, and those of a page that failed as late
     * after it. A node that has just started sees all the others down at first.
     */
    @VisibleForTesting
    static final long MIN_QUIET_MS = TimeUnit.SECONDS.toMillis(60);

    /** What a node sends before it waits for the acknowledgements: the size of a page of the hints files. */
    private static final int HINTS_PAGE_BYTES = 512 * 1024;

    /** How long after an old hint, and after the last time, the others are asked. */
    @VisibleForTesting
    static final long ASK_INTERVAL_MS = 2000;

    private static final long CHECK_INTERVAL_MS = 1000;

    private static final Logger logger = LoggerFactory.getLogger(AwaitedHints.class);

    @Nullable
    private static volatile AwaitedHints node;

    private final Clock clock;
    private final BooleanSupplier isUp;
    private final HintHolders holders;
    /** The wait, null when there is none. Changed by the synchronized methods, and read by each search. */
    @Nullable
    private volatile Wait wait;
    /** When the last old hint came, or the wait started. Guarded by this. */
    private long lastNanos;
    /** When the others were asked, or were not to be asked before the interval was over. Guarded by this. */
    private long lastAskedNanos;
    /** What the others said since the last old hint, or since all were asked again. Guarded by this. */
    private Answers answers = new Answers();
    /** The nodes of the ring that held hints when they last answered in this wait. Guarded by this. */
    private final Map<InetAddressAndPort, HeldHints> withHints = new HashMap<>();
    /** Those of them that are up and do not send them. */
    private volatile Set<InetAddressAndPort> paused = Set.of();
    /** Those of them that are down. */
    private volatile Set<InetAddressAndPort> down = Set.of();
    /** The paused ones that the log has for this wait. Guarded by this. */
    private final Set<InetAddressAndPort> loggedAsPaused = new HashSet<>();
    /** The same of those that are down. Guarded by this. */
    private final Set<InetAddressAndPort> loggedAsDown = new HashSet<>();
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

    private static final class Answers
    {
        /** The nodes that have not answered yet. */
        final Set<InetAddressAndPort> asked = new HashSet<>();
        final Map<InetAddressAndPort, HeldHints> last = new HashMap<>();
        /** How many times some nodes were asked. */
        int rounds;
        /** Whether one has come since the last look. */
        boolean areNew;

        /** Whether nobody has said that it holds hints, and nobody was asked again. */
        boolean areOfOneRound()
        {
            if (rounds > 1)
                return false;
            for (HeldHints held : last.values())
            {
                if (held != HeldHints.NONE)
                    return false;
            }
            return true;
        }
    }

    /**
     * @param isUp whether the others can send hints to this node
     */
    @VisibleForTesting
    AwaitedHints(Clock clock, BooleanSupplier isUp, HintHolders holders)
    {
        this.clock = clock;
        this.isUp = isUp;
        this.holders = holders;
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
        AwaitedHints installed = new AwaitedHints(Clock.Global.clock(), AwaitedHints::isNodeUp,
                                                  HintHolders.install());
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
     * @return the nodes that hold hints for this one and do not send them, as an operator has paused it
     */
    public static Set<InetAddressAndPort> pausedHolders()
    {
        AwaitedHints hints = node;
        return hints == null ? Set.of() : hints.paused();
    }

    @VisibleForTesting
    Set<InetAddressAndPort> paused()
    {
        return paused;
    }

    /**
     * @return the nodes that held hints for this one when they last answered, and are down
     */
    public static Set<InetAddressAndPort> downHolders()
    {
        AwaitedHints hints = node;
        return hints == null ? Set.of() : hints.down();
    }

    @VisibleForTesting
    Set<InetAddressAndPort> down()
    {
        return down;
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
        expectHints();
    }

    /** What the others have said does not count any more. */
    private void expectHints()
    {
        lastNanos = clock.nanoTime();
        lastAskedNanos = lastNanos;
        answers = new Answers();
    }

    private void start(String reason)
    {
        wait = new Wait(clock);
        expectHints();
        withHints.clear();
        loggedAsPaused.clear();
        loggedAsDown.clear();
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
     * Ends the wait when it is time, asks the others when it is time, and logs that the limit is over or was raised.
     */
    @VisibleForTesting
    void check()
    {
        if (!isTimeToLook())
            return;
        // not under the lock, which each old hint takes: the ring can have many nodes
        Map<InetAddressAndPort, Boolean> others = holders.others();
        Set<InetAddressAndPort> toAsk = new HashSet<>();
        Answers current = look(others, toAsk);
        for (InetAddressAndPort holder : toAsk)
            holders.ask(holder, held -> answered(current, holder, held));
    }

    /**
     * @return whether it is time to ask the others, or one has answered
     */
    private synchronized boolean isTimeToLook()
    {
        if (wait == null)
            return false;
        if (!isUp.getAsBoolean())
        {
            wait = new Wait(clock);
            expectHints();
            return false;
        }
        long now = clock.nanoTime();
        if (now - wait.startNanos >= limitNanos())
        {
            logEnd("json_index.search_returning_node_after (" + limit() + ") is over, and hints can still come");
            // as long as hints come they are of this wait, and start no other
            if (now - lastNanos >= TimeUnit.MILLISECONDS.toNanos(quietMs()))
                end();
            return false;
        }
        if (!isEndToBeLogged)
            logStart();
        return answers.areNew || isTimeToAsk(now);
    }

    private boolean isTimeToAsk(long now)
    {
        return now - lastAskedNanos >= TimeUnit.MILLISECONDS.toNanos(ASK_INTERVAL_MS);
    }

    /**
     * Ends the wait when no node holds hints.
     *
     * @param others the other nodes, and whether each can be asked
     * @param toAsk receives those to ask now
     * @return where their answers go
     */
    private synchronized Answers look(Map<InetAddressAndPort, Boolean> others, Set<InetAddressAndPort> toAsk)
    {
        // it ended, or a hint came, meanwhile
        if (wait == null)
            return answers;
        answers.areNew = false;
        withHints.keySet().retainAll(others.keySet());
        findUndelivered(others);
        long now = clock.nanoTime();
        Set<InetAddressAndPort> notAsked = new TreeSet<>();
        boolean canHaveHints = false;
        for (Map.Entry<InetAddressAndPort, Boolean> other : others.entrySet())
        {
            InetAddressAndPort holder = other.getKey();
            if (answers.last.get(holder) == HeldHints.NONE)
                continue;
            if (other.getValue() || withHints.containsKey(holder))
                canHaveHints = true;
            else
                notAsked.add(holder);
        }
        long quietMs = quietMs();
        boolean isQuiet = now - lastNanos >= TimeUnit.MILLISECONDS.toNanos(quietMs);
        boolean isOver = !canHaveHints && (notAsked.isEmpty() || isQuiet);
        if (isOver && answers.areOfOneRound())
        {
            logEnd(notAsked.isEmpty() ? "the other nodes hold no hints for it"
                                      : "no hint of an old write has come for " +
                                        TimeUnit.MILLISECONDS.toSeconds(quietMs) + " seconds. These nodes are down " +
                                        "or of an older release, and can still have some: " + notAsked);
            end();
            return answers;
        }
        // those that have said that they hold none can have received some since, as from a node that leaves the ring
        if (isOver)
            answers = new Answers();
        if (isOver || isTimeToAsk(now))
        {
            lastAskedNanos = now;
            for (Map.Entry<InetAddressAndPort, Boolean> other : others.entrySet())
            {
                // one question at a time
                InetAddressAndPort holder = other.getKey();
                if (other.getValue() && answers.last.get(holder) != HeldHints.NONE && answers.asked.add(holder))
                    toAsk.add(holder);
            }
            if (!toAsk.isEmpty())
                answers.rounds++;
        }
        return answers;
    }

    private void end()
    {
        wait = null;
        answers = new Answers();
        withHints.clear();
        paused = Set.of();
        down = Set.of();
    }

    /**
     * @param held null when no answer came
     */
    private synchronized void answered(Answers asked, InetAddressAndPort holder, @Nullable HeldHints held)
    {
        // an old hint came since
        if (asked != answers)
            return;
        answers.asked.remove(holder);
        answers.areNew = true;
        if (held == null)
            return;
        answers.last.put(holder, held);
        if (held == HeldHints.NONE)
            withHints.remove(holder);
        else
            withHints.put(holder, held);
    }

    /** Finds the nodes that hold hints and do not deliver them. */
    private void findUndelivered(Map<InetAddressAndPort, Boolean> others)
    {
        Set<InetAddressAndPort> nowPaused = new TreeSet<>();
        Set<InetAddressAndPort> nowDown = new TreeSet<>();
        for (Map.Entry<InetAddressAndPort, HeldHints> holder : withHints.entrySet())
        {
            if (!others.get(holder.getKey()))
                nowDown.add(holder.getKey());
            else if (holder.getValue() == HeldHints.PAUSED)
                nowPaused.add(holder.getKey());
        }
        if (loggedAsPaused.addAll(nowPaused))
            logger.warn("These nodes can hold hints for this one, and their delivery is paused. Until nodetool " +
                        "resumehandoff on them, or for {}, the sorts and the counts of the JSON indexes search other " +
                        "replicas: {}", limit(), nowPaused);
        if (loggedAsDown.addAll(nowDown))
            logger.warn("These nodes went down and can hold hints for this one. Until they are up again, or for {}, " +
                        "the sorts and the counts of the JSON indexes search other replicas: {}", limit(), nowDown);
        paused = nowPaused;
        down = nowDown;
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
     * @return how long no old hint comes before none is expected of the nodes that cannot be asked: twice what a
     * page takes, or more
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
