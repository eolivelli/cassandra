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

package org.apache.cassandra.index.json.matcher;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.index.json.query.TextQuery;

/**
 * The tokens of one path index that the conditions of a filter look for. A document is analyzed once for all of them,
 * and only the tokens that a condition names are kept.
 */
final class WantedTokens
{
    private static final int TOKENS_BETWEEN_CHECKS = 1024;

    private final TextIndex index;
    /** By the path where a condition looks for them, or {@link TextIndex#EVERY_PATH}. */
    private final Map<Integer, Set<Bytes>> byPath = new HashMap<>();

    WantedTokens(TextIndex index)
    {
        this.index = index;
    }

    /**
     * To be called for every condition before the first document.
     */
    void add(TextQuery text)
    {
        Set<Bytes> tokens = byPath.computeIfAbsent(text.path(), path -> new HashSet<>());
        for (Set<Bytes> word : text.words())
            tokens.addAll(word);
    }

    /**
     * @param stopped asked every 1,024 tokens
     * @throws OperationStoppedException as soon as {@code stopped} says so
     */
    Found findIn(ObjectValue document, BooleanSupplier stopped)
    {
        Found found = new Found(stopped);
        // the text of the other paths is not analyzed when no condition reads it
        int path = byPath.size() == 1 ? byPath.keySet().iterator().next() : TextIndex.EVERY_PATH;
        if (found.missing > 0)
            index.analyze(document, path, found);
        return found;
    }

    /**
     * Those of the tokens that a document has.
     */
    final class Found implements TextIndex.TokenVisitor
    {
        private final BooleanSupplier stopped;
        private final Map<Integer, Set<Bytes>> found = new HashMap<>();
        private int missing;
        private int tokens;

        private Found(BooleanSupplier stopped)
        {
            this.stopped = stopped;
            for (Map.Entry<Integer, Set<Bytes>> wanted : byPath.entrySet())
            {
                found.put(wanted.getKey(), new HashSet<>());
                missing += wanted.getValue().size();
            }
        }

        @Override
        public boolean token(Bytes term, int positionIncrement, int path)
        {
            if (++tokens % TOKENS_BETWEEN_CHECKS == 0 && stopped.getAsBoolean())
                throw new OperationStoppedException();
            add(TextIndex.EVERY_PATH, term);
            add(path, term);
            return missing > 0;
        }

        private void add(int path, Bytes term)
        {
            Set<Bytes> wanted = byPath.get(path);
            if (wanted != null && wanted.contains(term) && found.get(path).add(term))
                missing--;
        }

        /**
         * @param text one of those that were {@link WantedTokens#add added}
         */
        boolean hasEveryWord(TextQuery text)
        {
            // a text that has no word matches nothing
            if (text.words().isEmpty())
                return false;
            Set<Bytes> tokens = found.get(text.path());
            for (Set<Bytes> word : text.words())
            {
                if (!hasAny(tokens, word))
                    return false;
            }
            return true;
        }

        private boolean hasAny(Set<Bytes> tokens, Set<Bytes> word)
        {
            for (Bytes alternative : word)
            {
                if (tokens.contains(alternative))
                    return true;
            }
            return false;
        }
    }
}
