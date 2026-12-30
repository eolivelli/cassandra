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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * BM25 with k1 = 1.2 and b = 0.75 over documents that are lists of words, for the tests of the searches by score. The
 * arithmetic is that of Lucene, so that equal scores are equal here too. An index has the length of a document of 40
 * words or more less than exactly.
 */
public final class ReferenceScores
{
    /** Those replaced and removed too, which count until their segment is merged or has no other ones. */
    private final List<List<String>> documents = new ArrayList<>();

    public static RankedText.Word word(int occurrences, String... alternatives)
    {
        Set<Bytes> tokens = new HashSet<>();
        for (String alternative : alternatives)
            tokens.add(Bytes.wrap(alternative.getBytes(StandardCharsets.UTF_8)));
        return new RankedText.Word(tokens, occurrences);
    }

    public void add(List<String> document)
    {
        documents.add(document);
    }

    public void remove(List<String> document)
    {
        documents.remove(document);
    }

    /**
     * @return 0 when the document has none of the words
     */
    public float score(List<RankedText.Word> words, List<String> document)
    {
        long withText = documents.stream().filter(one -> !one.isEmpty()).count();
        float average = (float) (documents.stream().mapToLong(List::size).sum() / (double) withText);
        float inverse = 1f / (1.2f * ((1 - 0.75f) + 0.75f * document.size() / average));
        double score = 0;
        for (RankedText.Word word : words)
        {
            float best = 0;
            for (Bytes token : word.alternatives)
            {
                String text = new String(token.array(), StandardCharsets.UTF_8);
                int frequency = Collections.frequency(document, text);
                if (frequency == 0)
                    continue;
                long with = documents.stream().filter(one -> one.contains(text)).count();
                float idf = (float) Math.log(1 + (withText - with + 0.5D) / (with + 0.5D));
                float weight = word.occurrences * idf;
                best = Math.max(best, weight - weight / (1f + frequency * inverse));
            }
            score += best;
        }
        return (float) score;
    }
}
