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

package org.apache.cassandra.index.sai.utils;

/**
 * Thrown when an automaton intersection with a SAI terms dictionary (see {@code TermsReader#intersect} and
 * {@code TrieMemoryIndex#automatonMatch}) visits more dictionary terms than the caller-supplied cap. The cap
 * bounds the work done by a single wildcard/regexp/fuzzy query over a dictionary segment; callers may either
 * surface the failure to the client or fall back to a post-filtering strategy.
 */
public class AutomatonTermsExceededException extends RuntimeException
{
    private final int maxVisitedTerms;

    public AutomatonTermsExceededException(int maxVisitedTerms)
    {
        super(String.format("Automaton query visited more than the maximum allowed %d terms in an index segment", maxVisitedTerms));
        this.maxVisitedTerms = maxVisitedTerms;
    }

    public int maxVisitedTerms()
    {
        return maxVisitedTerms;
    }
}
