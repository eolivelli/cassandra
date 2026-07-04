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

package org.apache.cassandra.perfparity.engine;

import java.util.SplittableRandom;

/**
 * The per-engine operations the runners drive. Implementations must be thread-safe: one instance is
 * shared by all worker threads.
 */
public interface EngineClient extends AutoCloseable
{
    String engineName();

    /** Create schema (idempotent) and wait until searches are servable. */
    void setupSchema() throws Exception;

    /** Remove all rows/documents so a load produces exactly the requested corpus. */
    void truncate() throws Exception;

    /** Upsert the deterministic row for {@code id}. */
    void write(long id) throws Exception;

    /** Point read by primary key / _id; returns whether the row was found. */
    boolean readById(long id) throws Exception;

    /** Execute workload search #queryIndex (parameters drawn from rnd) and consume the results. */
    void search(int queryIndex, SplittableRandom rnd) throws Exception;

    /**
     * Called once after a load phase. OpenSearch refreshes the index here: unlike Cassandra (immediately
     * queryable writes), OpenSearch is near-real-time — documents become searchable on refresh.
     */
    void finishLoad() throws Exception;

    /**
     * Cheap sanity check that the corpus loaded earlier matches {@code expectedRows}, run before a mixed
     * phase: throws (fails the run loudly) on a gross mismatch instead of benchmarking an unloaded engine,
     * where reads/searches would return all-empty "successes". Default no-op for in-memory test fakes.
     */
    default void verifyCorpus(long expectedRows) throws Exception
    {
    }

    @Override
    void close();
}
