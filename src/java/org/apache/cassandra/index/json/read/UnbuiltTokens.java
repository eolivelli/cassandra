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

import org.apache.cassandra.index.json.engine.TokenIntervals;

/**
 * The tokens for which the shards of an index may lack rows that the table has, at one moment. Immutable: a token goes
 * from one of the two parts to the other when more rows are received for it, so a read takes both at once.
 */
public final class UnbuiltTokens
{
    public static final UnbuiltTokens NONE = new UnbuiltTokens(TokenIntervals.NONE, TokenIntervals.NONE);

    private final TokenIntervals notIndexed;
    private final TokenIntervals incomplete;

    /**
     * @param incomplete those that are not indexed too count only as such
     */
    public UnbuiltTokens(TokenIntervals notIndexed, TokenIntervals incomplete)
    {
        this.notIndexed = notIndexed;
        this.incomplete = TokenIntervals.difference(incomplete, notIndexed);
    }

    /** @return those that a read does not search and reports */
    public TokenIntervals notIndexed()
    {
        return notIndexed;
    }

    /** @return others, which lack a few rows that the table has got lately: a read reports those that it searches */
    public TokenIntervals incomplete()
    {
        return incomplete;
    }
}
