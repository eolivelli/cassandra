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

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import com.google.common.base.Preconditions;

/**
 * The words by which a search ranks the documents: a document has a score when its field has a token of any of them.
 * The score is the sum of those of its words, each as many times as the text has it. That of a word with alternatives
 * is the one of its best alternative.
 */
public final class RankedText
{
    private final FieldDescription field;
    private final List<Word> words;
    private final Set<Bytes> tokens = new LinkedHashSet<>();

    /**
     * @param field of tokens, with the lengths of the documents
     * @param words no two of them with the same alternatives
     */
    public RankedText(FieldDescription field, List<Word> words)
    {
        Preconditions.checkArgument(field.type() == FieldType.TEXT, "Field %s cannot rank", field);
        this.field = field;
        this.words = List.copyOf(words);
        for (Word word : words)
            tokens.addAll(word.alternatives);
    }

    public FieldDescription field()
    {
        return field;
    }

    List<Word> words()
    {
        return words;
    }

    /**
     * @return the alternatives of all the words, each once
     */
    Set<Bytes> tokens()
    {
        return tokens;
    }

    public static final class Word
    {
        final Set<Bytes> alternatives;
        final int occurrences;

        /**
         * @param alternatives at least one
         * @param occurrences how many times the text has the word, at least 1
         */
        public Word(Set<Bytes> alternatives, int occurrences)
        {
            Preconditions.checkArgument(!alternatives.isEmpty() && occurrences > 0,
                                        "A word with %s tokens, %s times", alternatives.size(), occurrences);
            this.alternatives = alternatives;
            this.occurrences = occurrences;
        }
    }
}
