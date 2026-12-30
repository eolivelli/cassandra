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

import java.util.HashMap;
import java.util.Map;

/**
 * How frequent the tokens of a {@link RankedText} are in the shards of a node, and how long their documents: with the
 * same statistics the scores of two shards can be compared. The documents that were replaced or removed count until a
 * merge drops them.
 * <p>
 * Thread-safe. All the shards are to be added before the first search.
 */
public final class TextStatistics
{
    private final RankedText text;
    private final Map<Bytes, Frequency> frequencies = new HashMap<>();
    private long documents;
    private long documentsWithText;
    private long tokensOfDocuments;
    private long tokens;

    static final class Frequency
    {
        long documents;
        long occurrences;
    }

    public TextStatistics(RankedText text)
    {
        this.text = text;
        for (Bytes token : text.tokens())
            frequencies.put(token, new Frequency());
    }

    public RankedText text()
    {
        return text;
    }

    /**
     * Adds those of a shard, for the same text. They are complete: no other thread adds to them.
     */
    public synchronized void add(TextStatistics shard)
    {
        addDocuments(shard.documents, shard.documentsWithText, shard.tokensOfDocuments, shard.tokens);
        shard.frequencies.forEach((token, frequency) -> addToken(token, frequency.documents, frequency.occurrences));
    }

    /**
     * Adds those of a segment.
     *
     * @param documentsWithText those that have a token in the field
     * @param tokensOfDocuments the different tokens of each document, over all the documents
     * @param tokens of all the documents, repeated ones included
     */
    synchronized void addDocuments(long documents, long documentsWithText, long tokensOfDocuments, long tokens)
    {
        this.documents += documents;
        this.documentsWithText += documentsWithText;
        this.tokensOfDocuments += tokensOfDocuments;
        this.tokens += tokens;
    }

    /**
     * Adds a segment that has a token of the text.
     */
    synchronized void addToken(Bytes token, long documents, long occurrences)
    {
        Frequency frequency = frequencies.get(token);
        frequency.documents += documents;
        frequency.occurrences += occurrences;
    }

    synchronized Frequency frequency(Bytes token)
    {
        return frequencies.get(token);
    }

    synchronized long documents()
    {
        return documents;
    }

    synchronized long documentsWithText()
    {
        return documentsWithText;
    }

    synchronized long tokensOfDocuments()
    {
        return tokensOfDocuments;
    }

    synchronized long tokens()
    {
        return tokens;
    }
}
