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

package org.apache.cassandra.index.json.engine;

import com.google.common.base.Preconditions;

/**
 * One token of an analyzed text.
 */
public final class TextToken
{
    private final Bytes term;
    private final int positionIncrement;

    /**
     * @param positionIncrement distance from the position of the previous token of the field: 0 for a token at the same
     * position, more than 1 for a gap. The first token of a field has at least 1.
     */
    public TextToken(Bytes term, int positionIncrement)
    {
        Preconditions.checkArgument(positionIncrement >= 0, "Negative position increment %s", positionIncrement);
        this.term = term;
        this.positionIncrement = positionIncrement;
    }

    public Bytes term()
    {
        return term;
    }

    public int positionIncrement()
    {
        return positionIncrement;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof TextToken
               && positionIncrement == ((TextToken) other).positionIncrement
               && term.equals(((TextToken) other).term);
    }

    @Override
    public int hashCode()
    {
        return 31 * term.hashCode() + positionIncrement;
    }

    @Override
    public String toString()
    {
        return term + "+" + positionIncrement;
    }
}
